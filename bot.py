import asyncio
import math
import os
import sqlite3
from collections import Counter
from datetime import datetime

import httpx
from telegram import Chat, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# ==========================================
# CONFIG
# ==========================================

TOKEN = os.getenv("BOT_TOKEN","8315041903:AAH4SkVeb2vN1t1EMYtGWx7OWYcoWHvdTYY")
if not TOKEN:
    raise RuntimeError("Chua cau hinh BOT_TOKEN trong Railway Variables")
API_URL = "https://wtxmd52.tele68.com/v1/txmd5/sessions"

# ID group chạy 24/24 (để rỗng [] nếu muốn cho mọi nhóm; thêm nhiều ID cách nhau bởi dấu phẩy)
GROUP_IDS = [
    -1006038792755,
]

# Tùy chọn thêm user ID admin toàn cục nếu cần (để rỗng [] để dùng quyền admin thật của nhóm Telegram)
ADMIN_IDS: set[int] = set()

POLL_SECONDS = 5
HISTORY_SIZE = 30
RECENT_SHOW_LIMIT = 6
DB = os.getenv("DB_PATH", "auto_tx.db")
LEVELS = [1, 2, 5, 12, 25, 55]

client: httpx.AsyncClient | None = None
poll_task: asyncio.Task | None = None


# ==========================================
# GROUP & ADMIN HELPERS
# ==========================================

def is_group_chat(chat: Chat | None) -> bool:
    return bool(chat and chat.type in ("group", "supergroup"))


def is_allowed_group(chat_id: int | None) -> bool:
    if chat_id is None:
        return False
    allowed = {int(g) for g in GROUP_IDS}
    if not allowed:
        return True
    return int(chat_id) in allowed


async def is_group_admin(
    context: ContextTypes.DEFAULT_TYPE, chat_id: int, user_id: int | None
) -> bool:
    if not user_id:
        return False
    if int(user_id) in ADMIN_IDS:
        return True
    try:
        member = await context.bot.get_chat_member(chat_id=chat_id, user_id=user_id)
        return member.status in ("administrator", "creator")
    except TelegramError:
        return False


# ==========================================
# DATABASE
# ==========================================

def db():
    conn = sqlite3.connect(DB, timeout=15)
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn


def init_db():
    with db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS results (
                id INTEGER PRIMARY KEY,
                result TEXT,
                point INTEGER,
                dices TEXT,
                created_at TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                chat_id INTEGER PRIMARY KEY,
                auto INTEGER DEFAULT 1,
                level INTEGER DEFAULT 0
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS predictions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER,
                target_id INTEGER,
                prediction TEXT,
                sample_rate REAL,
                level INTEGER,
                actual TEXT DEFAULT '',
                status TEXT DEFAULT 'PENDING',
                created_at TEXT,
                UNIQUE(chat_id, target_id)
            )
        """)


def ensure_user(chat_id):
    with db() as conn:
        conn.execute("INSERT OR IGNORE INTO users(chat_id) VALUES (?)", (int(chat_id),))
        row = conn.execute(
            "SELECT auto, level FROM users WHERE chat_id=?", (int(chat_id),)
        ).fetchone()
    return row if row else (1, 0)


def seed_groups():
    for gid in GROUP_IDS:
        ensure_user(int(gid))


def get_all_targets():
    with db() as conn:
        rows = [row[0] for row in conn.execute("SELECT chat_id FROM users").fetchall()]
    allowed = {int(g) for g in GROUP_IDS}
    if allowed:
        return [cid for cid in rows if int(cid) in allowed]
    return [cid for cid in rows if int(cid) < 0]


def save_result(item):
    session_id = int(item["id"])
    result = str(item["resultTruyenThong"]).upper()
    if result not in ("TAI", "XIU"):
        return False

    dices = item.get("dices", [])
    point = int(item.get("point", sum(dices) if dices else 0))

    with db() as conn:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO results (id, result, point, dices, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                session_id,
                result,
                point,
                ",".join(map(str, dices)),
                datetime.now().strftime("%d/%m/%Y %H:%M:%S"),
            ),
        )
    return cur.rowcount > 0


def get_results(limit=HISTORY_SIZE):
    with db() as conn:
        rows = conn.execute(
            "SELECT id, result, point, dices FROM results ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return [{"id": r[0], "result": r[1], "point": r[2], "dices": r[3]} for r in rows]


def get_all_results_asc():
    with db() as conn:
        rows = conn.execute(
            "SELECT id, result, point, dices FROM results ORDER BY id ASC"
        ).fetchall()
    return [{"id": r[0], "result": r[1], "point": r[2], "dices": r[3]} for r in rows]


def get_last_id():
    with db() as conn:
        row = conn.execute("SELECT MAX(id) FROM results").fetchone()
    return row[0] or 0


def get_recent_preds(chat_id, limit=3):
    with db() as conn:
        rows = conn.execute(
            """
            SELECT prediction
            FROM predictions
            WHERE chat_id=? AND status IN ('WIN', 'LOSE')
            ORDER BY target_id DESC LIMIT ?
            """,
            (chat_id, limit),
        ).fetchall()
    return [r[0] for r in rows if r[0] in ("TAI", "XIU")]


# ==========================================
# API & STATISTICAL ALGORITHM
# ==========================================

async def fetch_api():
    assert client is not None
    response = await client.get(API_URL)
    response.raise_for_status()
    data = response.json()

    if not isinstance(data, dict):
        raise ValueError("API không trả về JSON object")

    items = [
        x for x in data.get("list", [])
        if isinstance(x, dict) and "id" in x and "resultTruyenThong" in x
    ]
    if not items:
        raise ValueError("Không tìm thấy dữ liệu kỳ hợp lệ")

    items.sort(key=lambda x: int(x["id"]), reverse=True)
    return items


def get_streak(seq):
    """Trả về (side, length) của chuỗi liên tiếp tính từ phần tử đầu tiên (mới nhất)."""
    if not seq:
        return None, 0
    first = seq[0]
    length = 0
    for val in seq:
        if val == first:
            length += 1
        else:
            break
    return first, length


def _side_sign(side: str) -> float:
    if side == "TAI":
        return 1.0
    if side == "XIU":
        return -1.0
    return 0.0


def _point_signal(history: list[dict], limit: int = 12) -> float:
    weighted_sum = 0.0
    weight_total = 0.0
    decay = 0.85

    valid = [
        x for x in history[:limit]
        if isinstance(x.get("point"), int) and x["point"] > 0
    ]
    for idx, item in enumerate(valid):
        w = decay ** idx
        norm_dev = max(-1.0, min(1.0, (item["point"] - 10.5) / 6.5))
        weighted_sum += norm_dev * w
        weight_total += w

    return (weighted_sum / weight_total) if weight_total > 0 else 0.0


def _pattern_signal(seq: list[str]) -> tuple[float, int]:
    if len(seq) < 3:
        return 0.0, 0

    signals: list[float] = []
    streak_side, streak_len = get_streak(seq)
    opp_side = "XIU" if seq[0] == "TAI" else "TAI"

    if streak_side in ("TAI", "XIU") and streak_len >= 3:
        if streak_len <= 4:
            signals.append(_side_sign(streak_side) * 0.45)
        else:
            break_strength = min(0.85, 0.45 + (streak_len - 4) * 0.10)
            signals.append(_side_sign(opp_side) * break_strength)

    if len(seq) >= 4 and (
        seq[0] != seq[1] and seq[1] != seq[2] and seq[2] != seq[3]
    ):
        signals.append(_side_sign(opp_side) * 0.50)

    if len(seq) >= 4 and (
        seq[0] == seq[1]
        and seq[2] == seq[3]
        and seq[0] != seq[2]
    ):
        signals.append(_side_sign(opp_side) * 0.45)

    if not signals:
        return 0.0, 0

    return max(-1.0, min(1.0, sum(signals) / len(signals))), len(signals)


def _markov1_signal(seq: list[str]) -> float:
    if len(seq) < 2:
        return 0.0

    chrono = list(reversed(seq))
    counts = {
        ("TAI", "TAI"): 0,
        ("TAI", "XIU"): 0,
        ("XIU", "TAI"): 0,
        ("XIU", "XIU"): 0,
    }
    for a, b in zip(chrono, chrono[1:]):
        if (a, b) in counts:
            counts[(a, b)] += 1

    last_side = seq[0]
    alpha = 1.0
    same_c = counts[(last_side, last_side)]
    opp_c = counts[("TAI", "XIU") if last_side == "TAI" else ("XIU", "TAI")]

    p_same = (same_c + alpha) / (same_c + opp_c + 2 * alpha)
    signed_from_last = (p_same - 0.5) * 2.0
    return max(-1.0, min(1.0, signed_from_last * _side_sign(last_side)))


def _markov2_signal(seq: list[str]) -> float:
    if len(seq) < 4:
        return 0.0

    chrono = list(reversed(seq))
    transitions: dict[tuple[str, str], dict[str, int]] = {}
    for a, b, c in zip(chrono, chrono[1:], chrono[2:]):
        ctx = (a, b)
        if ctx not in transitions:
            transitions[ctx] = {"TAI": 0, "XIU": 0}
        transitions[ctx][c] += 1

    cur_ctx = (seq[1], seq[0])
    bucket = transitions.get(cur_ctx, {"TAI": 0, "XIU": 0})
    alpha = 0.75
    total = bucket["TAI"] + bucket["XIU"] + 2 * alpha
    p_tai = (bucket["TAI"] + alpha) / total
    return max(-1.0, min(1.0, (p_tai - 0.5) * 2.0))


def _window_decay_signal(seq: list[str], window: int, decay: float = 0.88) -> float:
    sub = seq[:window]
    if not sub:
        return 0.0

    num = 0.0
    den = 0.0
    for idx, side in enumerate(sub):
        w = decay ** idx
        num += _side_sign(side) * w
        den += w

    return (num / den) if den > 0 else 0.0


def _momentum_signal(seq: list[str], window: int = 6) -> float:
    if len(seq) < window:
        return 0.0
    recent_3 = sum(_side_sign(s) for s in seq[:3]) / 3.0
    prev_3 = sum(_side_sign(s) for s in seq[3:6]) / 3.0
    return max(-1.0, min(1.0, (recent_3 * 0.65) + ((recent_3 - prev_3) * 0.35)))


def _chop_penalty(seq: list[str], window: int = 8) -> float:
    sub = seq[:window]
    if len(sub) < 3:
        return 0.0

    flips = sum(1 for a, b in zip(sub, sub[1:]) if a != b)
    max_flips = len(sub) - 1
    flip_ratio = flips / max_flips if max_flips > 0 else 0.0

    if flip_ratio <= 0.65:
        return 0.0
    return min(0.15, (flip_ratio - 0.65) * 0.40)


def predict(history, recent_preds=None):
    valid_history = [
        x for x in history[:HISTORY_SIZE]
        if isinstance(x, dict) and x.get("result") in ("TAI", "XIU")
    ]
    recent = [x["result"] for x in valid_history]
    if not recent:
        return None, 0.0

    s_short = _window_decay_signal(recent, window=5, decay=0.82)
    s_mid = _window_decay_signal(recent, window=10, decay=0.88)
    s_long = _window_decay_signal(recent, window=20, decay=0.92)
    s_markov1 = _markov1_signal(recent)
    s_markov2 = _markov2_signal(recent)
    s_pattern, pat_count = _pattern_signal(recent)
    s_momentum = _momentum_signal(recent, window=6)
    s_point = _point_signal(valid_history, limit=12)

    components = [
        (s_short, 0.19),
        (s_mid, 0.14),
        (s_long, 0.09),
        (s_markov1, 0.14),
        (s_markov2, 0.10),
        (s_pattern, 0.16),
        (s_momentum, 0.08),
        (s_point, 0.10),
    ]

    weighted_score = sum(val * w for val, w in components)
    total_w = sum(w for _, w in components)
    norm_score = weighted_score / total_w if total_w > 0 else 0.0

    active_signs = [
        math.copysign(1.0, val)
        for val, _ in components
        if abs(val) >= 0.08
    ]
    if active_signs:
        majority_sign = 1.0 if norm_score >= 0 else -1.0
        agreement = sum(1 for s in active_signs if s == majority_sign) / len(active_signs)
    else:
        agreement = 0.5

    opp_side = "XIU" if recent[0] == "TAI" else "TAI"

    if abs(norm_score) < 0.03:
        pred = opp_side
        rate = 51.5
    else:
        pred = "TAI" if norm_score > 0 else "XIU"
        strength = min(1.0, abs(norm_score) * 1.50)
        penalty = _chop_penalty(recent, window=8)
        raw_rate = (
            51.0
            + strength * 22.5
            + (agreement - 0.5) * 14.0
            + min(pat_count, 2) * 1.5
            - penalty * 100.0
        )
        rate = max(51.5, min(83.0, raw_rate))

    if recent_preds and len(recent_preds) >= 2:
        if recent_preds[0] == pred and recent_preds[1] == pred and rate < 64.0:
            pred = "XIU" if pred == "TAI" else "TAI"
            rate = max(51.0, round(100.0 - rate, 1))

    return pred, round(rate, 1)


def run_backtest(min_warmup: int = 5):
    rows = get_all_results_asc()
    if len(rows) <= min_warmup:
        return None

    wins = 0
    losses = 0
    cur_lose_streak = 0
    max_lose_streak = 0
    level_idx = 0
    max_level_idx = 0
    recent_preds: list[str] = []

    for idx in range(min_warmup, len(rows)):
        desc_window = list(reversed(rows[:idx]))[-HISTORY_SIZE:]
        pred, _ = predict(desc_window, recent_preds=recent_preds)
        if pred not in ("TAI", "XIU"):
            continue

        actual = rows[idx]["result"]
        recent_preds.insert(0, pred)
        recent_preds = recent_preds[:3]

        if pred == actual:
            wins += 1
            cur_lose_streak = 0
            level_idx = 0
        else:
            losses += 1
            cur_lose_streak += 1
            max_lose_streak = max(max_lose_streak, cur_lose_streak)
            level_idx = min(level_idx + 1, len(LEVELS) - 1)
            max_level_idx = max(max_level_idx, level_idx)

    total = wins + losses
    winrate = (wins / total * 100.0) if total > 0 else 0.0
    return {
        "total": total,
        "wins": wins,
        "losses": losses,
        "winrate": round(winrate, 1),
        "max_lose_streak": max_lose_streak,
        "max_level_pct": LEVELS[max_level_idx],
    }


# ==========================================
# FORMAT & KEYBOARD
# ==========================================

def format_side(side):
    s = str(side).upper()
    if s == "TAI":
        return "TÀI"
    if s == "XIU":
        return "XỈU"
    return "CHƯA CÓ"


def main_keyboard():
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📊 THỐNG KÊ", callback_data="stats"),
            InlineKeyboardButton("📜 LỊCH SỬ", callback_data="history"),
        ],
        [
            InlineKeyboardButton("📈 CẦU HIỆN TẠI", callback_data="cau"),
            InlineKeyboardButton("🔄 KIỂM TRA API", callback_data="check"),
        ],
    ])


def format_compact_item(idx, target_id, pred, status, level):
    side_txt = "Tài" if str(pred).upper() == "TAI" else "Xỉu"
    pct = LEVELS[level] if 0 <= level < len(LEVELS) else LEVELS[0]
    icon = "✅" if status == "WIN" else ("❌" if status == "LOSE" else "⏳")
    return f"{idx}. #{target_id} • {side_txt} {pct}% {icon}"


def get_recent_history(chat_id, limit=RECENT_SHOW_LIMIT):
    with db() as conn:
        rows = conn.execute(
            """
            SELECT target_id, prediction, actual, status, level
            FROM predictions
            WHERE chat_id=?
            ORDER BY target_id DESC LIMIT ?
            """,
            (chat_id, limit),
        ).fetchall()
    return rows


def get_active_run_range(chat_id, target_id):
    with db() as conn:
        last_win = conn.execute(
            """
            SELECT target_id
            FROM predictions
            WHERE chat_id=? AND status='WIN'
            ORDER BY target_id DESC LIMIT 1
            """,
            (chat_id,),
        ).fetchone()
        min_after_id = last_win[0] if last_win else 0

        first_pending = conn.execute(
            """
            SELECT MIN(target_id)
            FROM predictions
            WHERE chat_id=? AND status='PENDING' AND target_id > ?
            """,
            (chat_id, min_after_id),
        ).fetchone()

    start_id = first_pending[0] if (first_pending and first_pending[0]) else target_id
    if start_id == target_id:
        return f"#{target_id}"
    return f"#{start_id}-#{target_id}"


def prediction_message(chat_id, target_id, pred, rate, level):
    old_rows = get_recent_history(chat_id, limit=RECENT_SHOW_LIMIT)
    side_txt = "Tài" if str(pred).upper() == "TAI" else "Xỉu"
    run_range = get_active_run_range(chat_id, target_id)

    lines = [
        f"🎯 <b>KỲ #{target_id}</b> • <b>{format_side(pred)}</b> ({rate:.1f}%)",
        f"💵 Nấc: <b>{LEVELS[level]}%</b> • Chuỗi: <b>{run_range}</b> ⏳",
        "",
        f"<b>Gần nhất ({RECENT_SHOW_LIMIT} kỳ):</b>",
    ]

    if old_rows:
        for idx, (t_id, p_side, _, st, lvl) in enumerate(old_rows, start=1):
            lines.append(format_compact_item(idx, t_id, p_side, st, lvl))
    else:
        lines.append("• Chưa có dữ liệu cũ")

    lines.append(f"▶️ Đang chạy: {run_range} • {side_txt} {LEVELS[level]}% ⏳")
    return "\n".join(lines)


def settle_message(session_id, pred, actual, won, next_level):
    badge = "✅ TRÚNG" if won else "❌ TRƯỢT"
    return (
        f"📌 <b>KỲ #{session_id}</b> — {badge}\n"
        f"🔮 Dự đoán: <b>{format_side(pred)}</b> | Thực tế: <b>{format_side(actual)}</b>\n"
        f"💵 Nấc kế: <b>{LEVELS[next_level]}%</b>"
    )


# ==========================================
# PREDICTIONS & ENGINE
# ==========================================

def get_pending(chat_id):
    with db() as conn:
        return conn.execute(
            """
            SELECT target_id, prediction, sample_rate, level
            FROM predictions
            WHERE chat_id=? AND status='PENDING'
            ORDER BY target_id DESC LIMIT 1
            """,
            (chat_id,),
        ).fetchone()


def create_prediction(chat_id, latest_id):
    recent_preds = get_recent_preds(chat_id, limit=3)
    pred, rate = predict(get_results(HISTORY_SIZE), recent_preds=recent_preds)
    if pred not in ("TAI", "XIU"):
        return None

    _, level = ensure_user(chat_id)
    target_id = latest_id + 1

    with db() as conn:
        conn.execute(
            """
            INSERT OR IGNORE INTO predictions
            (chat_id, target_id, prediction, sample_rate, level, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                chat_id,
                target_id,
                pred,
                rate,
                level,
                datetime.now().strftime("%d/%m/%Y %H:%M:%S"),
            ),
        )
    return get_pending(chat_id)


async def safe_send(app, chat_id, text):
    if not is_allowed_group(chat_id):
        return
    try:
        await app.bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode="HTML",
            reply_markup=main_keyboard(),
        )
    except TelegramError as e:
        print(f"SEND ERROR ({chat_id}): {e}")


async def settle_predictions(app, session_id, actual):
    with db() as conn:
        rows = conn.execute(
            """
            SELECT chat_id, prediction, level
            FROM predictions
            WHERE target_id=? AND status='PENDING'
            """,
            (session_id,),
        ).fetchall()

    for chat_id, pred, level in rows:
        if not is_allowed_group(chat_id):
            continue
        won = pred == actual
        next_level = 0 if won else min(level + 1, len(LEVELS) - 1)
        status = "WIN" if won else "LOSE"

        with db() as conn:
            conn.execute(
                "UPDATE predictions SET actual=?, status=? WHERE chat_id=? AND target_id=?",
                (actual, status, chat_id, session_id),
            )
            conn.execute("UPDATE users SET level=? WHERE chat_id=?", (next_level, chat_id))

        await safe_send(
            app,
            chat_id,
            settle_message(session_id, pred, actual, won, next_level),
        )


async def send_next_prediction(app, chat_id, latest_id):
    if not is_allowed_group(chat_id):
        return
    if get_pending(chat_id):
        return
    row = create_prediction(chat_id, latest_id)
    if row:
        target_id, pred, rate, level = row
        await safe_send(
            app,
            chat_id,
            prediction_message(chat_id, target_id, pred, rate, level),
        )


async def process_new_session(app, item):
    session_id = int(item["id"])
    actual = str(item["resultTruyenThong"]).upper()
    if not save_result(item):
        return

    await settle_predictions(app, session_id, actual)

    targets = get_all_targets()
    for chat_id in targets:
        await send_next_prediction(app, chat_id, session_id)


async def auto_loop(app):
    last_seen = get_last_id()

    while True:
        try:
            items = await fetch_api()
            if last_seen == 0:
                for item in reversed(items):
                    save_result(item)
                last_seen = get_last_id()

                for chat_id in get_all_targets():
                    await send_next_prediction(app, chat_id, last_seen)
            else:
                new_items = sorted(
                    (x for x in items if int(x["id"]) > last_seen),
                    key=lambda x: int(x["id"]),
                )
                for item in new_items:
                    await process_new_session(app, item)
                    last_seen = max(last_seen, int(item["id"]))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print("API ERROR:", e)

        await asyncio.sleep(POLL_SECONDS)


async def post_init(app):
    global client, poll_task
    seed_groups()
    client = httpx.AsyncClient(
        timeout=15,
        headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
    )
    poll_task = asyncio.create_task(auto_loop(app))


async def post_shutdown(app):
    global client, poll_task
    if poll_task:
        poll_task.cancel()
        try:
            await poll_task
        except asyncio.CancelledError:
            pass
    if client:
        await client.aclose()


# ==========================================
# COMMANDS & CALLBACKS
# ==========================================

def build_cau_text():
    items = get_results(20)
    if not items:
        return "📭 Chưa có dữ liệu cầu."
    seq = [x["result"] for x in items]
    streak_side, streak_len = get_streak(seq)
    c10 = Counter(seq[:10])
    visual = " ".join("T" if s == "TAI" else "X" for s in reversed(seq[:15]))
    return (
        f"📈 <b>CẦU 15 KỲ:</b> <code>{visual}</code>\n"
        f"🔥 Chuỗi: <b>{format_side(streak_side)} ({streak_len})</b>\n"
        f"📊 10 kỳ: <b>TÀI {c10.get('TAI', 0)}</b> • <b>XỈU {c10.get('XIU', 0)}</b>"
    )


def _check_group_update(update: Update) -> bool:
    chat = update.effective_chat
    return is_group_chat(chat) and is_allowed_group(chat.id if chat else None)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _check_group_update(update):
        return
    chat_id = update.effective_chat.id
    ensure_user(chat_id)
    await update.effective_message.reply_text(
        "💰 <b>TXMD5 BOT</b>\n"
        "Lệnh: /stats • /history • /cau • /resetlevel • /backtest",
        parse_mode="HTML",
        reply_markup=main_keyboard(),
    )


async def cau_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _check_group_update(update):
        return
    await update.effective_message.reply_text(
        build_cau_text(), parse_mode="HTML", reply_markup=main_keyboard()
    )


async def backtest_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _check_group_update(update):
        return
    res = run_backtest()
    if not res:
        await update.effective_message.reply_text(
            "📭 Chưa đủ dữ liệu kỳ lịch sử để backtest.",
            reply_markup=main_keyboard(),
        )
        return

    await update.effective_message.reply_text(
        f"🧪 <b>BACKTEST ({res['total']} kỳ)</b>\n"
        f"✅ Đúng: <b>{res['wins']}</b> | ❌ Sai: <b>{res['losses']}</b> | Tỷ lệ: <b>{res['winrate']}%</b>\n"
        f"📉 Chuỗi sai tối đa: <b>{res['max_lose_streak']}</b> | Nấc cao nhất: <b>{res['max_level_pct']}%</b>",
        parse_mode="HTML",
        reply_markup=main_keyboard(),
    )


async def resetlevel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _check_group_update(update):
        return
    chat_id = update.effective_chat.id
    ensure_user(chat_id)
    with db() as conn:
        conn.execute("UPDATE users SET level=0 WHERE chat_id=?", (chat_id,))
    await update.effective_message.reply_text(
        f"♻️ Đã đặt lại nấc về <b>{LEVELS[0]}%</b>.",
        parse_mode="HTML",
        reply_markup=main_keyboard(),
    )


async def _send_history(chat_id: int, message):
    with db() as conn:
        rows = conn.execute(
            """
            SELECT target_id, prediction, actual, status, level
            FROM predictions
            WHERE chat_id=?
            ORDER BY target_id DESC LIMIT 10
            """,
            (chat_id,),
        ).fetchall()

    if not rows:
        await message.reply_text("📭 Chưa có lịch sử dự đoán.", reply_markup=main_keyboard())
        return

    icons = {"WIN": "✅", "LOSE": "❌", "PENDING": "⏳"}
    lines = ["📜 <b>LỊCH SỬ (10 KỲ)</b>"]
    for target, pred, actual, status, level in rows:
        actual_str = format_side(actual) if actual else "Chờ"
        lines.append(
            f"{icons.get(status, '⏳')} #{target}: {format_side(pred)} → {actual_str} ({LEVELS[level]}%)"
        )

    await message.reply_text("\n".join(lines), parse_mode="HTML", reply_markup=main_keyboard())


async def _send_stats(chat_id: int, message):
    with db() as conn:
        total, wins, losses = conn.execute(
            """
            SELECT
                COUNT(*),
                COALESCE(SUM(CASE WHEN status='WIN' THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN status='LOSE' THEN 1 ELSE 0 END), 0)
            FROM predictions
            WHERE chat_id=? AND status IN ('WIN', 'LOSE')
            """,
            (chat_id,),
        ).fetchone()

    rate = (wins / total * 100) if total else 0.0
    await message.reply_text(
        f"📊 <b>THỐNG KÊ ({total} kỳ)</b>\n"
        f"✅ Đúng: <b>{wins}</b> | ❌ Sai: <b>{losses}</b> | Tỷ lệ: <b>{rate:.1f}%</b>",
        parse_mode="HTML",
        reply_markup=main_keyboard(),
    )


async def history_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _check_group_update(update):
        return
    await _send_history(update.effective_chat.id, update.effective_message)


async def stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _check_group_update(update):
        return
    await _send_stats(update.effective_chat.id, update.effective_message)


async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not _check_group_update(update):
        if query:
            await query.answer()
        return

    chat_id = update.effective_chat.id
    user_id = update.effective_user.id if update.effective_user else None
    admin_only_buttons = {"stats", "history", "check"}

    if query.data in admin_only_buttons:
        if not await is_group_admin(context, chat_id, user_id):
            await query.answer("⛔ Chỉ admin nhóm mới được dùng nút này!", show_alert=True)
            return

    await query.answer()

    if query.data == "stats":
        await _send_stats(chat_id, query.message)
    elif query.data == "history":
        await _send_history(chat_id, query.message)
    elif query.data == "cau":
        await query.message.reply_text(
            build_cau_text(), parse_mode="HTML", reply_markup=main_keyboard()
        )
    elif query.data == "check":
        try:
            latest = (await fetch_api())[0]
            await query.message.reply_text(
                f"📡 <b>API OK</b> • Kỳ <b>#{latest['id']}</b>\n"
                f"🎲 {latest.get('dices')} (Tổng <b>{latest.get('point')}</b>) → <b>{format_side(latest['resultTruyenThong'])}</b>",
                parse_mode="HTML",
                reply_markup=main_keyboard(),
            )
        except Exception as e:
            await query.message.reply_text(f"❌ LỖI API:\n{e}", reply_markup=main_keyboard())


async def private_silent_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Nhắn riêng bot luôn im lặng
    return


# ==========================================
# MAIN
# ==========================================

def main():
    init_db()
    seed_groups()
    app = (
        Application.builder()
        .token(TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("cau", cau_command))
    app.add_handler(CommandHandler("backtest", backtest_command))
    app.add_handler(CommandHandler("resetlevel", resetlevel_command))
    app.add_handler(CommandHandler("history", history_command))
    app.add_handler(CommandHandler("stats", stats_command))
    app.add_handler(CallbackQueryHandler(button_handler))
    app.add_handler(MessageHandler(filters.ChatType.PRIVATE, private_silent_handler))

    print("TXMD5 BOT DANG CHAY 24/24...")
    app.run_polling()


if __name__ == "__main__":
    main()