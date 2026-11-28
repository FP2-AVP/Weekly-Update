"""
Weekly Market Stage Table -> Google Sheets (Tesseract OCR, no AI tokens)

อ่านรูปตาราง "Weekly Market Stage Table" (Pine Script) รูปเดียว แล้วบันทึก
- แท็บสินทรัพย์ 20 แท็บ (ACWI ... BTCUSD, SHILLER): คอลัมน์ A–O รายสัปดาห์
- แท็บ LEI: Date / Value (% YoY) / Directions รายเดือน

หลักการ: ตรวจทุกแถวก่อน ถ้ามีปัญหาแม้แถวเดียว จะไม่บันทึกอะไรเลย

ใช้งานบน GitHub Actions:   python table_ocr.py
ทดสอบกับรูปในเครื่อง:        python table_ocr.py --local path/to/image.png
"""

import io
import json
import os
import re
import sys
from datetime import date, datetime
from difflib import SequenceMatcher

import cv2
import numpy as np
import pytesseract

# ---------------------------------------------------------------------------
# การตั้งค่า
# ---------------------------------------------------------------------------

# ชื่อแถวในตาราง (ตามลำดับ) -> ชื่อแท็บในชีต
ASSETS = [
    ("ACWI", "ACWI"), ("SPX", "SPX"), ("SX5E", "SX5E"), ("NI225", "NI225"),
    ("EEM", "EEM"), ("AAXJ", "AAXJ"), ("MCHI", "MCHI"), ("000300", "000300"),
    ("SENSEX", "SENSEX"), ("SET", "SET"), ("VN30", "VN30"), ("IXN", "IXN"),
    ("IXJ", "IXJ"), ("IGF", "IGF"), ("REET", "REET"), ("CLR", "CLR"),
    ("PF_REIT", "PF"), ("XAUUSD", "XAUUSD"), ("BTCUSD", "BTCUSD"),
    ("SHILLER", "SHILLER"),
]
# แท็บที่ระบบสร้างให้ได้ถ้ายังไม่มี (แท็บอื่นต้องมีอยู่แล้ว กันแท็บขยะ)
CREATABLE_TABS = {"SHILLER"}
# แถวที่ใช้ "ค่าล่าสุด" (ข้อมูลรายเดือน) วันที่ในแถวอาจไม่ใช่วันจันทร์ของสัปดาห์
LATEST_MODE_ROWS = {"SHILLER"}

LEI_TAB = "LEI"
LEI_DIRECTION_TH = {"UP": "เพิ่มขึ้น", "DOWN": "ลดลง", "FLAT": "คงที่"}

HEADERS = [
    "DATE", "FILENAME", "OPEN", "HIGH", "LOW", "CLOSE", "CHANGE", "% CHANGE",
    "SMA20", "SMA40", "Alert 20", "Streak 20", "Alert 40", "Streak 40",
    "Market Stage",
]

COLS = ["ASSET", "WEEK", "OPEN", "HIGH", "LOW", "CLOSE", "CHANGE", "CHANGE_PCT",
        "SMA20", "SMA40", "ALERT20", "STREAK20", "ALERT40", "STREAK40", "STAGE"]
NUM_COLS = {"OPEN", "HIGH", "LOW", "CLOSE", "CHANGE", "CHANGE_PCT", "SMA20",
            "SMA40", "STREAK20", "STREAK40"}

SCOPES = [
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/spreadsheets",
]

# ---------------------------------------------------------------------------
# ตรรกะเดียวกับ Apps Script (compareNumbers, calculateStreak, calculateMarketStage)
# ---------------------------------------------------------------------------


def compare(a, b):
    tol = max(abs(a), abs(b), 1) * 1e-9
    d = a - b
    return 0 if abs(d) <= tol else (1 if d > 0 else -1)


def next_streak(cmp, prev):
    if cmp > 0:
        return prev + 1 if prev >= 0 else 1
    if cmp < 0:
        return prev - 1 if prev <= 0 else -1
    return prev


def market_stage(close, sma20, sma40):
    m, c20, c40 = compare(sma20, sma40), compare(close, sma20), compare(close, sma40)
    if m <= 0:
        if c40 >= 0:
            return "Stage 2: The Accumulation"
        if c20 > 0:
            return "Stage 1: The Recovery"
        return "Stage 6: The Bear"
    if c20 > 0:
        return "Stage 3: The Bull"
    if c40 >= 0:
        return "Stage 4: The Warning"
    return "Stage 5: The Distribution"


def alert(high, low, sma, streak):
    touch = compare(high, sma) >= 0 and compare(sma, low) >= 0
    return "!" if touch or abs(streak) == 1 else ""


# ---------------------------------------------------------------------------
# OCR
# ---------------------------------------------------------------------------


def _line_positions(mask, axis, min_frac):
    proj = mask.sum(axis=axis) / 255
    idx = np.where(proj > mask.shape[axis] * min_frac)[0]
    groups, cur = [], []
    for i in idx:
        if cur and i - cur[-1] > 2:
            groups.append(int(np.mean(cur)))
            cur = []
        cur.append(i)
    if cur:
        groups.append(int(np.mean(cur)))
    return groups


def _binarize_lines(gray):
    return cv2.adaptiveThreshold(gray, 255, cv2.ADAPTIVE_THRESH_MEAN_C,
                                 cv2.THRESH_BINARY_INV, 15, 5)


def find_grid(gray):
    """คืนค่า (ขอบคอลัมน์ 16 เส้น, รายการแถว [(y0, y1)]) ของตาราง"""
    h, w = gray.shape
    edges = _binarize_lines(gray)
    hmask = cv2.morphologyEx(edges, cv2.MORPH_OPEN,
                             cv2.getStructuringElement(cv2.MORPH_RECT, (w // 6, 1)))
    ys = _line_positions(hmask, 1, 0.3)
    if len(ys) < 5:
        raise ValueError("ไม่พบเส้นตารางในรูป")
    gaps = np.diff(ys)
    step = np.median(gaps)
    rows = [(ys[i], ys[i + 1]) for i in range(len(ys) - 1)
            if abs(gaps[i] - step) <= 0.2 * step]
    top, bot = rows[0][0], rows[-1][1]

    band = _binarize_lines(gray[top:bot])
    vmask = cv2.morphologyEx(band, cv2.MORPH_OPEN,
                             cv2.getStructuringElement(cv2.MORPH_RECT, (1, max(5, (bot - top) // 2))))
    xs = _line_positions(vmask, 0, 0.9)

    # ความกว้างของตาราง จากเส้นแนวนอนที่อยู่ตรงกลางตาราง
    yb = rows[len(rows) // 2][0]
    strip = _binarize_lines(gray[max(0, yb - 3):yb + 4])
    hx = np.where(cv2.morphologyEx(strip, cv2.MORPH_OPEN,
                                   cv2.getStructuringElement(cv2.MORPH_RECT, (w // 6, 1))).max(axis=0) > 0)[0]
    left = hx.min()
    start = min(range(len(xs)), key=lambda i: abs(xs[i] - left))
    xs = xs[start:start + 16]
    if len(xs) != 16:
        raise ValueError(f"พบเส้นคอลัมน์ {len(xs)} เส้น (ควรเป็น 16)")
    return xs, rows


def _ocr_once(c, height, kind):
    s = height / max(1, c.shape[0])
    c = cv2.resize(c, None, fx=s, fy=s, interpolation=cv2.INTER_CUBIC)
    _, b = cv2.threshold(c, 0, 255, cv2.THRESH_BINARY + cv2.THRESH_OTSU)
    if b.mean() < 127:
        b = 255 - b
    b = cv2.copyMakeBorder(b, 30, 30, 30, 30, cv2.BORDER_CONSTANT, value=255)
    cfg = "--psm 7"
    if kind == "num":
        cfg += " -c tessedit_char_whitelist=0123456789.-+%"
    elif kind == "date":
        cfg += " -c tessedit_char_whitelist=0123456789-"
    return pytesseract.image_to_string(b, config=cfg).strip()


# ขยายช่องให้สูงประมาณ 60 px (ขยายมากเกินไปทำให้เลข 5 กลายเป็น 9)
OCR_HEIGHTS = (60, 66, 54)


def ocr_cell(gray, x0, x1, y0, y1, kind):
    """อ่านช่องตาราง ตัวเลข/วันที่อ่าน 2-3 ขนาด แล้วเอาค่าที่ตรงกัน ถ้าไม่ตรงกันคืนค่าว่าง (= อ่านไม่ได้)"""
    c = gray[y0 + 3:y1 - 2, x0 + 4:x1 - 3]
    if c.size == 0:
        return ""
    if kind == "text":
        return _ocr_once(c, OCR_HEIGHTS[0], kind)
    a = _ocr_once(c, OCR_HEIGHTS[0], kind)
    b = _ocr_once(c, OCR_HEIGHTS[1], kind)
    if a == b:
        return a
    third = _ocr_once(c, OCR_HEIGHTS[2], kind)
    return third if third in (a, b) else ""


def to_num(text):
    t = (text or "").replace(",", "").replace("%", "").replace(" ", "")
    if not re.fullmatch(r"[+-]?\d+(\.\d+)?", t):
        return None
    return float(t)


def similarity(a, b):
    return SequenceMatcher(None, a.upper(), b.upper()).ratio()


def read_title(img_bgr, xs, rows):
    """อ่านหัวตาราง 'Week of YYYY-MM-DD (auto|manual)' (2 แถวเหนือแถวข้อมูลแรก)"""
    mn = img_bgr.min(axis=2)
    row_h = rows[0][1] - rows[0][0]
    y1 = rows[0][0] - row_h          # ขอบบนของแถวหัวคอลัมน์
    y0 = max(0, y1 - row_h)
    crop = mn[y0 + 2:y1 - 2, xs[0] + 3:xs[-1] - 3]
    crop = cv2.resize(crop, None, fx=4, fy=4, interpolation=cv2.INTER_CUBIC)
    b = np.where(crop > 200, 0, 255).astype(np.uint8)  # ตัวหนังสือสีขาว -> ดำ
    b = cv2.copyMakeBorder(b, 30, 30, 30, 30, cv2.BORDER_CONSTANT, value=255)
    text = pytesseract.image_to_string(b, config="--psm 7")
    m = re.search(r"(\d{4})\s*-\s*(\d{2})\s*-\s*(\d{2})", text)
    week = f"{m.group(1)}{m.group(2)}{m.group(3)}" if m else None
    # หัวตารางสีแดง = กราฟหลักไม่มีแท่งสัปดาห์นี้
    hsv = cv2.cvtColor(img_bgr[y0:y1, xs[0]:xs[-1]], cv2.COLOR_BGR2HSV)
    red = cv2.inRange(hsv, (0, 120, 80), (10, 255, 255)) | cv2.inRange(hsv, (170, 120, 80), (180, 255, 255))
    warning = bool(red.mean() > 60)
    return week, warning, text.strip()


def parse_table(image_bytes):
    img = cv2.imdecode(np.frombuffer(image_bytes, np.uint8), cv2.IMREAD_COLOR)
    if img is None:
        raise ValueError("เปิดไฟล์ภาพไม่ได้")
    xs, rows = find_grid(cv2.cvtColor(img, cv2.COLOR_BGR2GRAY))
    # ใช้ค่าต่ำสุดของ 3 สี: ตัวหนังสือสีแดง/เขียวบนพื้นขาวจะเข้มชัดเหมือนตัวดำ
    gray = img.min(axis=2)

    asset_rows, lei = [], None
    for (y0, y1) in rows:
        if gray[y0 + 3:y1 - 2, xs[0] + 4:xs[1] - 3].mean() < 110:
            continue  # แถวหัวคอลัมน์ (พื้นสีน้ำเงินเข้ม)
        first = ocr_cell(gray, xs[0], xs[1], y0, y1, "text")
        if similarity(first, "USLEI") > 0.6:
            lei = {
                "AS_OF": ocr_cell(gray, xs[1], xs[2], y0, y1, "date"),
                "INDEX": ocr_cell(gray, xs[2], xs[3], y0, y1, "num"),
                "YOY": ocr_cell(gray, xs[3], xs[4], y0, y1, "num"),
                "PREV_YOY": ocr_cell(gray, xs[4], xs[5], y0, y1, "num"),
                "DIRECTION": ocr_cell(gray, xs[5], xs[6], y0, y1, "text"),
            }
            continue
        rec = {"ASSET_RAW": first}
        for j, name in enumerate(COLS[1:], start=1):
            kind = "num" if name in NUM_COLS else "date" if name == "WEEK" else "text"
            rec[name] = ocr_cell(gray, xs[j], xs[j + 1], y0, y1, kind)
        asset_rows.append(rec)

    _, warning, title_text = read_title(img, xs, rows)
    # สัปดาห์ของตาราง = วันที่ที่พบบ่อยที่สุดในคอลัมน์ Week (ตัวดำบนพื้นขาว อ่านแม่นกว่าหัวตาราง)
    weeks = [re.sub(r"[^0-9]", "", r["WEEK"]) for (label, _), r in zip(ASSETS, asset_rows)
             if label not in LATEST_MODE_ROWS]
    weeks = [w for w in weeks if len(w) == 8]
    week = max(set(weeks), key=weeks.count) if weeks else None
    return {"WEEK_OF": week, "WARNING": warning, "TITLE": title_text,
            "ROWS": asset_rows, "LEI": lei}


# ---------------------------------------------------------------------------
# ตรวจความถูกต้อง
# ---------------------------------------------------------------------------


def check_rows(table, folder_date):
    """คืนค่า (records, problems). records = แถวที่ผ่านการตรวจ พร้อมค่าตัวเลข"""
    problems, records = [], []

    if table["WARNING"]:
        problems.append("หัวตารางเป็นสีแดง: กราฟหลักไม่มีแท่งสัปดาห์นี้ (เปลี่ยนกราฟเป็น BTCUSD แล้วแคปใหม่)")
    if table["WEEK_OF"] != folder_date:
        problems.append(f'หัวตารางคือสัปดาห์ "{table["WEEK_OF"]}" แต่โฟลเดอร์ชื่อ {folder_date}')
    if len(table["ROWS"]) != len(ASSETS):
        problems.append(f"อ่านได้ {len(table['ROWS'])} แถว (ควรเป็น {len(ASSETS)})")
        return records, problems

    week_start = datetime.strptime(folder_date, "%Y%m%d").date()

    for (label, tab), r in zip(ASSETS, table["ROWS"]):
        n = {k: to_num(r[k]) for k in NUM_COLS}
        must = ["OPEN", "HIGH", "LOW", "CLOSE", "CHANGE", "CHANGE_PCT", "SMA20", "SMA40"]
        bad = [k for k in must if n[k] is None]
        if bad:
            problems.append(f"{label}: อ่านค่าไม่ได้ ({', '.join(bad)}) ค่าที่อ่านได้: " +
                            ", ".join(f"{k}='{r[k]}'" for k in bad))
            continue
        o, h, l, c = n["OPEN"], n["HIGH"], n["LOW"], n["CLOSE"]
        chg, pct, s20, s40 = n["CHANGE"], n["CHANGE_PCT"], n["SMA20"], n["SMA40"]

        if not (l <= o <= h and l <= c <= h):
            problems.append(f"{label}: OHLC ไม่สมเหตุสมผล O={o} H={h} L={l} C={c}")
            continue
        if s20 <= 0 or s40 <= 0:
            problems.append(f"{label}: SMA ต้องมากกว่า 0")
            continue
        prev_close = c - chg
        if prev_close > 0:
            pct_calc = chg / prev_close * 100
            if abs(pct_calc - pct) > 0.02 + abs(pct) * 0.002:
                problems.append(f"{label}: % Change {pct}% ไม่ตรงกับ Change/ราคาก่อนหน้า ({pct_calc:.2f}%)")
                continue
        stage = market_stage(c, s20, s40)
        m = re.search(r"(\d)", r["STAGE"] or "")
        if not m or m.group(1) != stage.split(":")[0][-1]:
            problems.append(f"{label}: Stage ในรูป '{r['STAGE']}' ไม่ตรงกับที่คำนวณได้ '{stage}'")
            continue

        # วันที่ของแถวต้องอยู่ในสัปดาห์เดียวกัน (ยกเว้นข้อมูลรายเดือนที่ใช้ค่าล่าสุด)
        wk = re.sub(r"[^0-9]", "", r["WEEK"] or "")
        if label not in LATEST_MODE_ROWS:
            try:
                d = datetime.strptime(wk, "%Y%m%d").date()
                if not 0 <= (d - week_start).days < 7:
                    problems.append(f"{label}: วันที่ของแถว {d} ไม่อยู่ในสัปดาห์ {week_start}")
                    continue
            except ValueError:
                problems.append(f"{label}: อ่านวันที่ของแถวไม่ได้ ('{r['WEEK']}')")
                continue

        ocr_s20 = to_num(r["STREAK20"])
        ocr_s40 = to_num(r["STREAK40"])
        records.append({
            "label": label, "tab": tab,
            "OPEN": o, "HIGH": h, "LOW": l, "CLOSE": c, "CHANGE": chg,
            "CHANGE_PCT": pct, "SMA20": s20, "SMA40": s40, "STAGE": stage,
            "OCR_S20": int(ocr_s20) if ocr_s20 is not None else None,
            "OCR_S40": int(ocr_s40) if ocr_s40 is not None else None,
        })
    return records, problems


def check_lei(lei):
    """คืนค่า (dict หรือ None, problem หรือ None)"""
    if not lei:
        return None, "ไม่พบแถว LEI ใต้ตาราง"
    m = re.search(r"(\d{4})\D*(\d{2})", lei["AS_OF"] or "")
    yoy, prev = to_num(lei["YOY"]), to_num(lei["PREV_YOY"])
    if not m or yoy is None or prev is None:
        return None, f"LEI: อ่านค่าไม่ได้ ({lei})"
    expected = "UP" if yoy > prev else "DOWN" if yoy < prev else "FLAT"
    # ทิศทางคำนวณจาก % YoY เทียบเดือนก่อน (คำ UP/DOWN ในรูปไม่ต้องอ่าน)
    return {"MONTH": date(int(m.group(1)), int(m.group(2)), 1), "YOY": yoy,
            "DIRECTION": LEI_DIRECTION_TH[expected]}, None


# ---------------------------------------------------------------------------
# Google Drive / Sheets
# ---------------------------------------------------------------------------


def to_serial(d):
    return (d - date(1899, 12, 30)).days


def cell_to_date(v):
    if v in (None, ""):
        return None
    if isinstance(v, (int, float)):
        return date(1899, 12, 30).fromordinal(date(1899, 12, 30).toordinal() + int(v))
    s = str(v).strip()
    for fmt in ("%d/%m/%Y", "%Y-%m-%d", "%Y%m%d", "%d/%m/%y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            pass
    return None


def num(v):
    try:
        return float(str(v).replace(",", "").replace("%", ""))
    except (TypeError, ValueError):
        return None


def google_services():
    import gspread
    from google.oauth2.service_account import Credentials
    from googleapiclient.discovery import build

    info = json.loads(os.environ["GOOGLE_CREDENTIALS_JSON"])
    creds = Credentials.from_service_account_info(info, scopes=SCOPES)
    return build("drive", "v3", credentials=creds), gspread.authorize(creds)


def latest_folder_and_image(drive, parent_id):
    folders = drive.files().list(
        q=f"'{parent_id}' in parents and mimeType='application/vnd.google-apps.folder' and trashed=false",
        fields="files(id,name)", pageSize=1000).execute().get("files", [])
    folders = [f for f in folders if re.fullmatch(r"\d{8}", f["name"])]
    if not folders:
        raise RuntimeError("ไม่พบโฟลเดอร์ชื่อ YYYYMMDD")
    folder = max(folders, key=lambda f: f["name"])
    files = drive.files().list(
        q=f"'{folder['id']}' in parents and mimeType contains 'image/' and trashed=false",
        fields="files(id,name,modifiedTime)", orderBy="modifiedTime desc", pageSize=50,
    ).execute().get("files", [])
    if not files:
        raise RuntimeError(f"ไม่พบรูปในโฟลเดอร์ {folder['name']}")
    return folder["name"], files[0]


def download(drive, file_id):
    from googleapiclient.http import MediaIoBaseDownload
    buf = io.BytesIO()
    dl = MediaIoBaseDownload(buf, drive.files().get_media(fileId=file_id))
    done = False
    while not done:
        _, done = dl.next_chunk()
    return buf.getvalue()


def plan_writes(spreadsheet, records, lei, folder_date, filename):
    """เตรียมแถวที่จะเขียน (ยังไม่เขียน) คืนค่า (plan, skipped, warnings, problems)"""
    import gspread

    plan, skipped, warnings, problems = [], [], [], []
    week_date = datetime.strptime(folder_date, "%Y%m%d").date()
    titles = {ws.title: ws for ws in spreadsheet.worksheets()}

    for r in records:
        ws = titles.get(r["tab"])
        if ws is None and r["tab"] not in CREATABLE_TABS:
            problems.append(f"{r['label']}: ไม่พบแท็บชื่อ {r['tab']}")
            continue
        values = ws.get_all_values() if ws else []
        data = values[1:] if values else []
        if any(cell_to_date(row[0]) == week_date for row in data if row):
            skipped.append(r["tab"])
            continue

        # Streak: ใช้ค่าจาก TradingView (ในรูป) เป็นหลัก เพราะคำนวณจากประวัติทั้งหมด
        # ถ้าอ่านจากรูปไม่ได้ ค่อยคำนวณต่อจากแถวล่าสุดในชีต
        last = next((row for row in reversed(data) if len(row) >= 14 and num(row[11]) is not None
                     and num(row[13]) is not None), None)
        c20 = compare(r["CLOSE"], r["SMA20"])
        c40 = compare(r["CLOSE"], r["SMA40"])
        s20, s40 = r["OCR_S20"], r["OCR_S40"]
        for name, cmp_, seen, col in (("Streak 20", c20, s20, 11), ("Streak 40", c40, s40, 13)):
            ok_seen = seen is not None and seen != 0 and cmp_ * seen >= 0
            calc = next_streak(cmp_, int(num(last[col]))) if last else None
            if not ok_seen:
                if calc is None:
                    problems.append(f"{r['tab']}: อ่าน {name} จากรูปไม่ได้ และไม่มีแถวก่อนหน้าในชีต")
                    break
                warnings.append(f"{r['tab']}: อ่าน {name} จากรูปไม่ได้ ใช้ค่าที่คำนวณต่อจากชีต ({calc})")
                value = calc
            else:
                value = seen
                if calc is not None and calc != seen:
                    warnings.append(f"{r['tab']}: {name} ใช้ค่าจาก TradingView {seen} "
                                    f"(ต่อจากชีตจะได้ {calc} — แถวเก่าในชีตอาจคลาดเคลื่อน)")
            if name == "Streak 20":
                s20 = value
            else:
                s40 = value
        if any(p.startswith(f"{r['tab']}: อ่าน Streak") for p in problems):
            continue
        if last:
            prev_date = cell_to_date(last[0])
            if prev_date and 4 <= (week_date - prev_date).days <= 10:
                for name, new_v, old_v, limit in (("SMA20", r["SMA20"], num(last[8]), 0.06),
                                                   ("SMA40", r["SMA40"], num(last[9]), 0.04)):
                    if old_v and abs(new_v / old_v - 1) > limit:
                        problems.append(f"{r['tab']}: {name} {new_v} เปลี่ยนจากสัปดาห์ก่อน ({old_v}) "
                                        f"เกิน {limit:.0%} — น่าจะอ่านตัวเลขผิด")
            prev_close = num(last[5])
            if prev_close and abs((r["CLOSE"] - prev_close) - r["CHANGE"]) > max(0.011, abs(r["CLOSE"]) * 1e-4):
                warnings.append(f"{r['tab']}: Close สัปดาห์ก่อนในชีต {prev_close} ต่างจากในรูป "
                                f"({r['CLOSE'] - r['CHANGE']:.4f}) — อาจเป็นการปรับปันผล")

        row = [to_serial(week_date), filename, r["OPEN"], r["HIGH"], r["LOW"], r["CLOSE"],
               r["CHANGE"], r["CHANGE_PCT"], r["SMA20"], r["SMA40"],
               alert(r["HIGH"], r["LOW"], r["SMA20"], s20), s20,
               alert(r["HIGH"], r["LOW"], r["SMA40"], s40), s40, r["STAGE"]]
        plan.append(("asset", r["tab"], ws, row))

    if lei:
        ws = titles.get(LEI_TAB)
        if ws is None:
            problems.append(f"ไม่พบแท็บ {LEI_TAB}")
        else:
            shown = ws.get_all_values()
            months = {(d.year, d.month) for d in (cell_to_date(row[0]) for row in shown[1:] if row) if d}
            key = (lei["MONTH"].year, lei["MONTH"].month)
            if key in months:
                skipped.append(f"LEI {lei['MONTH']:%Y-%m}")
            else:
                # แถวแรกที่ช่อง Value (B) ว่าง ต่อจากแถวที่มีข้อมูลล่าสุด (ไม่เขียนไปท้ายแถว "-")
                formulas = ws.get("A1:C", value_render_option="FORMULA")
                last_filled = max((i for i, row in enumerate(shown) if len(row) > 1 and num(row[1]) is not None),
                                  default=0)
                target = last_filled + 2  # เลขแถวในชีต (1-based)
                frow = formulas[target - 1] if len(formulas) >= target else []
                cells = {"A": to_serial(lei["MONTH"]), "B": lei["YOY"], "C": lei["DIRECTION"]}
                for i, col in enumerate("AC"):
                    idx = 0 if col == "A" else 2
                    if len(frow) > idx and str(frow[idx]).startswith("="):
                        cells.pop(col)  # มีสูตรอยู่แล้ว ไม่เขียนทับ
                plan.append(("lei", LEI_TAB, ws, (target, cells)))
    return plan, skipped, warnings, problems


def write(spreadsheet, plan):
    for kind, tab, ws, row in plan:
        if kind == "lei":
            target, cells = row
            for col, value in cells.items():
                ws.update(range_name=f"{col}{target}", values=[[value]], value_input_option="RAW")
            if "A" in cells:
                ws.format(f"A{target}", {"numberFormat": {"type": "DATE", "pattern": "dd/mm/yyyy"}})
            print(f"LEI: เขียนแถว {target} -> {cells}")
            continue
        if ws is None:  # สร้างแท็บใหม่ (เฉพาะ CREATABLE_TABS)
            ws = spreadsheet.add_worksheet(tab, rows=1000, cols=len(HEADERS))
            ws.append_row(HEADERS, value_input_option="RAW")
            ws.format("1:1", {"textFormat": {"bold": True}})
        ws.append_row(row, value_input_option="RAW", insert_data_option="INSERT_ROWS",
                      table_range="A1")
        n = len(ws.col_values(1))
        ws.format(f"A{n}", {"numberFormat": {"type": "DATE", "pattern": "dd/mm/yyyy"}})


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------


def summary(lines):
    text = "\n".join(lines)
    print(text)
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.write(text.replace("\n", "  \n") + "\n")


def run_local(path):
    with open(path, "rb") as f:
        table = parse_table(f.read())
    if os.environ.get("OCR_MODE") == "preview":
        print(json.dumps(build_preview(table, table["WEEK_OF"] or "19000101"), ensure_ascii=False, indent=1)[:1500])
        return 0
    folder_date = table["WEEK_OF"] or "19000101"
    records, problems = check_rows(table, folder_date)
    lei, lei_problem = check_lei(table["LEI"])
    print(f"Week of: {table['WEEK_OF']}  warning={table['WARNING']}")
    for r in records:
        print(f"{r['label']:8} O={r['OPEN']:<10} H={r['HIGH']:<10} L={r['LOW']:<10} C={r['CLOSE']:<10} "
              f"chg={r['CHANGE']:<9} pct={r['CHANGE_PCT']:<7} sma20={r['SMA20']:<10} sma40={r['SMA40']:<10} "
              f"streak={r['OCR_S20']}/{r['OCR_S40']}  {r['STAGE']}")
    print("LEI:", lei or lei_problem)
    print(f"ผ่าน {len(records)}/{len(ASSETS)} แถว")
    for p in problems:
        print("ปัญหา:", p)
    return 0 if not problems and not lei_problem else 1


STAGING_TAB = "_STAGING"


def build_preview(table, folder_date):
    """ผลการอ่านสำหรับหน้าเว็บ: ทุกแถว (รวมแถวที่มีปัญหา) + รายการปัญหา — ยังไม่บันทึกลงแท็บ"""
    records, problems = check_rows(table, folder_date)
    ok_labels = {r["label"] for r in records}
    rows = []
    for (label, tab), r in zip(ASSETS, table["ROWS"]):
        row = {"label": label, "tab": tab, "week": r.get("WEEK", ""), "ok": label in ok_labels}
        for k in ("OPEN", "HIGH", "LOW", "CLOSE", "CHANGE", "CHANGE_PCT", "SMA20", "SMA40",
                  "STREAK20", "STREAK40"):
            row[k] = to_num(r.get(k))
        rows.append(row)
    for label, _ in ASSETS[len(rows):]:
        rows.append({"label": label, "tab": dict(ASSETS)[label], "ok": False})
    lei, lei_problem = check_lei(table["LEI"])
    raw = table["LEI"] or {}
    return {
        "week": folder_date, "tableWeek": table["WEEK_OF"], "warning": table["WARNING"],
        "rows": rows, "problems": problems + ([lei_problem] if lei_problem else []),
        "lei": {"month": raw.get("AS_OF", ""), "yoy": to_num(raw.get("YOY")),
                "prevYoy": to_num(raw.get("PREV_YOY")),
                "direction": lei["DIRECTION"] if lei else ""},
    }


def run_preview(drive, spreadsheet, file_id, request_id):
    """โหมดของหน้าเว็บ: อ่านรูปที่ระบุ แล้วเขียนผลเป็น JSON ลงแท็บ _STAGING"""
    try:
        ws = spreadsheet.worksheet(STAGING_TAB)
    except Exception:
        ws = spreadsheet.add_worksheet(STAGING_TAB, rows=5, cols=5)
    try:
        meta = drive.files().get(fileId=file_id, fields="id,name,parents").execute()
        parent = drive.files().get(fileId=meta["parents"][0], fields="name").execute()
        folder_date = parent["name"] if re.fullmatch(r"\d{8}", parent["name"]) else "19000101"
        result = build_preview(parse_table(download(drive, file_id)), folder_date)
        result["fileName"] = meta["name"]
        status = "done"
    except Exception as exc:  # ส่งข้อความ error กลับไปให้หน้าเว็บแสดง
        result, status = {"error": str(exc)}, "error"
    ws.update(range_name="A1:D1", values=[[json.dumps(result, ensure_ascii=False), status,
                                            datetime.utcnow().isoformat(), request_id]],
              value_input_option="RAW")
    print(f"preview {status}: {request_id}")


def main():
    if len(sys.argv) >= 3 and sys.argv[1] == "--local":
        sys.exit(run_local(sys.argv[2]))

    drive, gc = google_services()
    spreadsheet = gc.open(os.environ.get("SPREADSHEET_NAME", "Market Analysis"))
    if os.environ.get("OCR_MODE") == "preview":
        run_preview(drive, spreadsheet, os.environ["FILE_ID"], os.environ.get("REQUEST_ID", ""))
        return
    folder_date, image = latest_folder_and_image(drive, os.environ["PARENT_FOLDER_ID"])
    print(f"โฟลเดอร์ล่าสุด: {folder_date}  รูป: {image['name']}")

    table = parse_table(download(drive, image["id"]))
    records, problems = check_rows(table, folder_date)
    lei, lei_problem = check_lei(table["LEI"])
    if lei_problem:
        problems.append(lei_problem)

    if not problems:
        plan, skipped, warnings, more = plan_writes(spreadsheet, records, lei, folder_date, image["name"])
        problems += more
    if problems:
        summary([f"🛑 ยังไม่ได้บันทึก — สัปดาห์ {folder_date} ({image['name']})", "", *[f"- {p}" for p in problems],
                 "", "แก้ไข: แคปตารางใหม่ (ปุ่มกล้องใน TradingView) แล้วอัปโหลดเข้าโฟลเดอร์ แล้วรันอีกครั้ง"])
        for p in problems:
            print(f"::error::{p}")
        sys.exit(1)

    write(spreadsheet, plan)
    lines = [f"✅ บันทึกสัปดาห์ {folder_date} แล้ว {len(plan)} รายการ ({image['name']})"]
    if skipped:
        lines.append(f"⏭️ มีอยู่แล้ว (ข้าม): {', '.join(skipped)}")
    if warnings:
        lines += ["", "⚠️ ข้อสังเกต:", *[f"- {w}" for w in warnings]]
    summary(lines)


if __name__ == "__main__":
    main()
