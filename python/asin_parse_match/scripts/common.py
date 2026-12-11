"""公共工具：文本解码、标题/人名规范化、片长解析。

设计目标：
- 标题规范化要能弥合 Amazon 标题与 IMDb 标题的常见差异，例如
  "7 Grand Masters, DVD" vs "7 Grand Masters"，
  "bridge on the river kwai" vs "the bridge on the river kwai"。
- 人名规范化要能处理重音、逗号倒装（Last, First）、Jr./Sr. 后缀等。
保持纯标准库，便于直接运行。
"""

from __future__ import annotations

import re
import unicodedata
from typing import Iterable

# ---------------------------------------------------------------------------
# 解码
# ---------------------------------------------------------------------------

def decode_html_bytes(raw: bytes) -> str:
    """Amazon 页面编码混杂，优先 UTF-8，失败后回退 cp1252。"""
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("cp1252", errors="replace")


# ---------------------------------------------------------------------------
# 基础规范化
# ---------------------------------------------------------------------------

_WS_RE = re.compile(r"\s+")
_NON_ALNUM_RE = re.compile(r"[^0-9a-z]+")


def strip_accents(s: str) -> str:
    """去掉 Unicode 重音（José -> Jose）。"""
    s = unicodedata.normalize("NFKD", s)
    return "".join(ch for ch in s if not unicodedata.combining(ch))


def basic_clean(s: str) -> str:
    """大小写折叠 + 去重音 + 标点转空格 + 压缩空白。"""
    if not s:
        return ""
    s = strip_accents(str(s))
    s = s.replace("&", " and ")
    s = s.replace("’", "'").replace("‘", "'")
    s = s.casefold()
    s = _NON_ALNUM_RE.sub(" ", s)
    return _WS_RE.sub(" ", s).strip()


# ---------------------------------------------------------------------------
# 媒介格式
# ---------------------------------------------------------------------------

# 物理影视媒介（可作为“这是电影/影视碟片”的证据）
MOVIE_MEDIA = {
    "dvd", "blu-ray", "blu ray", "bluray", "vhs", "vhs tape",
    "hd dvd", "umd", "umd for psp", "laserdisc", "laser disc",
}

# 明显不是影视碟片的媒介
NON_MOVIE_MEDIA = {
    "hardcover", "paperback", "audio cd", "mp3 cd", "misc.", "misc",
    "accessory", "kindle edition", "board book",
}

_FORMAT_TOKEN_RE = re.compile(
    r"\b(dvd|blu[ -]?ray|bluray|vhs(?:\s+tape)?|hd[ -]?dvd|umd(?:\s+for\s+psp)?|"
    r"laser\s?disc|4k|uhd|ultra\s+hd|digital\s+copy|prime\s+video)\b",
    re.IGNORECASE,
)

_EDITION_TOKENS = {
    "special edition", "collector s edition", "collectors edition",
    "collector edition", "deluxe edition", "anniversary edition",
    "criterion collection", "the criterion collection", "restored edition",
    "remastered edition", "widescreen", "fullscreen", "full screen",
    "two disc", "2 disc", "3 disc", "multi disc", "disc set",
    "box set", "combo pack", "blu ray dvd combo", "dvd combo",
    "digital copy", "steelbook", "import", "ntsc", "pal",
}


def detect_media_format(texts: Iterable[str]) -> str:
    """从多个格式字段中抽取主媒介类型。优先级：Prime Video > Blu-ray > DVD > VHS..."""
    blob = " | ".join(t for t in texts if t).lower()
    if "prime video" in blob:
        return "Prime Video"
    if "blu-ray" in blob or "blu ray" in blob or "bluray" in blob:
        return "Blu-ray"
    if re.search(r"\bdvd\b", blob):
        return "DVD"
    if "vhs" in blob:
        return "VHS"
    if "hd dvd" in blob:
        return "HD DVD"
    if "umd" in blob:
        return "UMD"
    if "laserdisc" in blob or "laser disc" in blob:
        return "LaserDisc"
    if "hardcover" in blob or "paperback" in blob:
        return "Book"
    if "audio cd" in blob or "mp3 cd" in blob:
        return "Audio CD"
    return ""


# ---------------------------------------------------------------------------
# 片长解析
# ---------------------------------------------------------------------------

_RUNTIME_PATTERNS = [
    (re.compile(r"(\d+)\s*(?:h|hr|hrs|hour|hours)\b", re.I), 60),
    (re.compile(r"(\d+)\s*(?:m|min|mins|minute|minutes)\b", re.I), 1),
]


def parse_runtime_minutes(text: str) -> int | None:
    """解析 '1 hour and 52 minutes' / '1 h 31 min' / '6 hours'。"""
    if not text:
        return None
    total = 0
    found = False
    for pat, mult in _RUNTIME_PATTERNS:
        for m in pat.finditer(text):
            total += int(m.group(1)) * mult
            found = True
    if found:
        return total if total > 0 else None
    # 纯数字（可能本身是分钟）
    m = re.fullmatch(r"\s*(\d{2,3})\s*", text)
    if m:
        return int(m.group(1)) or None
    return None


# ---------------------------------------------------------------------------
# 标题规范化
# ---------------------------------------------------------------------------

_LEADING_ARTICLES = ("the ", "a ", "an ")

# 数字词 <-> 数字，覆盖常见片名开头
_NUM_WORDS = {
    "zero": "0", "one": "1", "two": "2", "three": "3", "four": "4",
    "five": "5", "six": "6", "seven": "7", "eight": "8", "nine": "9",
    "ten": "10", "eleven": "11", "twelve": "12", "thirteen": "13",
    "fourteen": "14", "fifteen": "15", "sixteen": "16", "seventeen": "17",
    "eighteen": "18", "nineteen": "19", "twenty": "20",
}
_NUM_TO_WORD = {v: k for k, v in _NUM_WORDS.items()}

_BRACKET_RE = re.compile(r"[\[\(\{]([^\[\]\(\)\{\}]*)[\]\)\}]")


def _strip_brackets(s: str) -> str:
    """去掉 [DVD]/(DVD) 之类格式/版本括号；保留 (500) 这类片名内容。"""
    def repl(m: re.Match) -> str:
        inner = basic_clean(m.group(1))
        if not inner:
            return " "
        # 年份括号（如 Before Sunrise (1995)）属于版本/发行信息，去掉
        if re.fullmatch(r"(19|20)\d{2}", inner):
            return " "
        # 语言/区域/版本/载体注释，去掉
        if re.search(
            r"\b(subtitled|subtitles|region|ntsc|pal|institutional|import|"
            r"steelbook|edition|collector|anniversary|widescreen|fullscreen|"
            r"blu|ray|dvd|vhs|disc|combo|unrated|rated)\b",
            inner,
        ):
            return " "
        inner_tokens = inner.split()
        is_noise = (
            inner in _EDITION_TOKENS
            or all(t in {"dvd", "blu", "ray", "bluray", "vhs", "tape", "hd", "umd",
                         "psp", "4k", "uhd", "digital", "copy", "disc", "set",
                         "edition", "special", "collector", "collectors", "deluxe",
                         "anniversary", "widescreen", "fullscreen", "full", "screen",
                         "restored", "remastered", "unrated", "rated", "color",
                         "colour", "black", "white", "ntsc", "pal", "import",
                         "two", "three", "multi", "combo", "pack", "box",
                         "ws", "fs", "p", "s", "superbit", "superbittm", "tin",
                         "colorized", "colorised", "decades", "collection", "with",
                         "cd", "and"} for t in inner_tokens)
        )
        if is_noise:
            return " "
        return " " + m.group(1) + " "
    return _BRACKET_RE.sub(repl, s)


def _drop_trailing_media(s: str) -> str:
    """去掉标题尾部的 ', DVD' / ' DVD' / ' - Blu-ray' 等。"""
    s = re.sub(
        r"[\s,\-–—:|/]+(dvd|blu[ -]?ray|bluray|vhs(?:\s+tape)?|hd[ -]?dvd|"
        r"umd(?:\s+for\s+psp)?|laser\s?disc|4k|uhd|ultra\s+hd)\s*$",
        "", s, flags=re.I,
    )
    return s


def _drop_trailing_edition(s: str) -> str:
    """去掉标题尾部的版本词（Special Edition / Widescreen / Dubbed in ... 等）。"""
    s = re.sub(r"[\s,\-–—:|/]+(dubbed|subtitled)\s+in\b.*$", "", s, flags=re.I)
    changed = True
    while changed:
        changed = False
        s2 = re.sub(
            r"[\s,\-–—:|/]+(special\s+collector'?s?|special|collector'?s?|deluxe|"
            r"anniversary|criterion)?\s*"
            r"(edition|widescreen|fullscreen|full\s+screen|version|restored|remastered|"
            r"box\s+set|combo\s+pack|disc\s+set|unrated|rated|ws|fs|superbit|"
            r"colorized|colorised|dubbed|subbed)\s*$",
            "", s, flags=re.I,
        )
        if s2 != s:
            s, changed = s2, True
    return s


def _num_variants(tokens: list[str]) -> list[list[str]]:
    """对数字词/数字做互转，返回若干 token 变体。"""
    variants = [tokens]
    # 词 -> 数字
    v1 = [_NUM_WORDS.get(t, t) for t in tokens]
    if v1 != tokens:
        variants.append(v1)
    # 数字 -> 词
    v2 = [_NUM_TO_WORD.get(t, t) for t in tokens]
    if v2 != tokens and v2 not in variants:
        variants.append(v2)
    return variants


def _int_to_words(n: int) -> str:
    ones = ["zero", "one", "two", "three", "four", "five", "six", "seven",
            "eight", "nine", "ten", "eleven", "twelve", "thirteen", "fourteen",
            "fifteen", "sixteen", "seventeen", "eighteen", "nineteen"]
    tens = ["", "", "twenty", "thirty", "forty", "fifty", "sixty", "seventy",
            "eighty", "ninety"]
    if n < 20:
        return ones[n]
    if n < 100:
        return tens[n // 10] + ((" " + ones[n % 10]) if n % 10 else "")
    return str(n)


_NUM_PHRASES = {tuple(_int_to_words(n).split()): str(n) for n in range(100)}


def _num_phrase_variants(tokens: list[str]) -> list[list[str]]:
    """数字与英文数词互换，支持 "32" <-> "thirty two" 这类多词形式。"""
    out = [tokens]
    # 数字 -> 数词
    res: list[str] = []
    changed = False
    for t in tokens:
        if t.isdigit() and 0 <= int(t) <= 99:
            res.extend(_int_to_words(int(t)).split())
            changed = True
        else:
            res.append(t)
    if changed and res not in out:
        out.append(res)

    # 数词 -> 数字（最长匹配优先）
    res2: list[str] = []
    i = 0
    changed2 = False
    while i < len(tokens):
        for size in (3, 2, 1):
            key = tuple(tokens[i:i + size])
            if key in _NUM_PHRASES:
                res2.append(_NUM_PHRASES[key])
                i += size
                changed2 = True
                break
        else:
            res2.append(tokens[i])
            i += 1
    if changed2 and res2 not in out:
        out.append(res2)
    return out


_ROMAN = {
    "i": "1", "ii": "2", "iii": "3", "iv": "4", "v": "5",
    "vi": "6", "vii": "7", "viii": "8", "ix": "9", "x": "10",
    "xi": "11", "xii": "12", "xiii": "13", "xiv": "14", "xv": "15",
    "xvi": "16", "xvii": "17", "xviii": "18", "xix": "19", "xx": "20",
}
_ROMAN_REV = {v: k for k, v in _ROMAN.items()}


def _roman_variants(tokens: list[str]) -> list[list[str]]:
    """罗马数字与阿拉伯数字互换（仅处理非首位 token，如 Rocky II <-> Rocky 2）。"""
    out = [tokens]
    to_digit = list(tokens)
    changed = False
    for i in range(1, len(to_digit)):
        if to_digit[i].lower() in _ROMAN:
            to_digit[i] = _ROMAN[to_digit[i].lower()]
            changed = True
    if changed and to_digit not in out:
        out.append(to_digit)

    to_roman = list(tokens)
    changed = False
    for i in range(1, len(to_roman)):
        if to_roman[i] in _ROMAN_REV:
            to_roman[i] = _ROMAN_REV[to_roman[i]]
            changed = True
    if changed and to_roman not in out:
        out.append(to_roman)
    return out


def _title_variants_from_base(base: str) -> set[str]:
    variants: set[str] = set()
    tokens = base.split()

    no_article = tokens
    for art in ("the", "a", "an"):
        if no_article and no_article[0] == art:
            no_article = no_article[1:]
            break

    for toks in (tokens, no_article):
        for tv in _num_variants(list(toks)):
            variants.add(" ".join(tv))
        for tv in _num_phrase_variants(list(toks)):
            variants.add(" ".join(tv))
        for tv in _roman_variants(list(toks)):
            variants.add(" ".join(tv))
    return {v for v in variants if v}


def title_variants(raw_title: str) -> set[str]:
    """把 Amazon 标题转成可用于 IMDb 精确匹配的若干规范键。

    返回的键均已 basic_clean；包含：
    - 基础键（去括号格式、去尾部媒介/版本词）
    - 去前置冠词键（the/a/an）
    - 数字词/数字互换键（含 "32" <-> "thirty two"）
    - 去撇号键（"Tol'able" -> "tolable"）
    - 冒号前主标题键（仅作为较弱候选，后续需人物证据佐证）
    """
    if not raw_title:
        return set()

    s = _strip_brackets(raw_title)
    s = _drop_trailing_media(s)
    s = _drop_trailing_edition(s)
    # 去掉尾部发行商字样（如 "RCA Columbia Pictures Home Video"）
    s = re.sub(
        r"\s+(rca|columbia|paramount|warner|universal|mca|fox|hbo|live|vestron|"
        r"anchor\s+bay|artisan|buena\s+vista|touchstone|new\s+line)\b.*?"
        r"\b(home\s+vid\w*|video|entertainment)\b.*$",
        "", s, flags=re.I,
    )

    # 处理 "7 Grand Masters, DVD"：逗号后若只剩媒介/版本词则丢弃
    parts = re.split(r"\s*[,;]\s*", s)
    if len(parts) > 1:
        tail = basic_clean(parts[-1])
        if tail and (
            tail in MOVIE_MEDIA or tail in _EDITION_TOKENS
            or all(t in {"dvd", "blu", "ray", "vhs", "tape", "edition", "set",
                         "disc", "special", "collector", "collectors"} for t in tail.split())
        ):
            s = " ".join(parts[:-1])

    base = basic_clean(s)
    if not base:
        return set()

    variants = _title_variants_from_base(base)
    # 括号内容可能是副标题/外语原名；从原始标题里完全去掉括号内容，补一份主标题
    nobracket = basic_clean(_BRACKET_RE.sub(" ", raw_title))
    nobracket = _drop_trailing_media(nobracket)
    nobracket = _drop_trailing_edition(nobracket)
    nobracket = re.sub(
        r"\s+(rca|columbia|paramount|warner|universal|mca|fox|hbo|live|vestron|"
        r"anchor\s+bay|artisan|buena\s+vista|touchstone|new\s+line)\b.*?"
        r"\b(home\s+vid\w*|video|entertainment)\b.*$",
        "", nobracket, flags=re.I,
    )
    if nobracket and nobracket != base:
        variants |= _title_variants_from_base(nobracket)
    # 撇号在 basic_clean 中会变成空格；再补一份直接删除撇号的写法
    nopos = basic_clean(s.replace("'", "").replace("’", ""))
    if nopos and nopos != base:
        variants |= _title_variants_from_base(nopos)

    # 冒号前主标题（例如 "Star Wars: Episode IV" -> "star wars"），弱候选
    if ":" in s:
        main = basic_clean(s.split(":", 1)[0])
        if main and len(main.split()) >= 2:
            variants.add(main)
            if main.startswith(_LEADING_ARTICLES):
                variants.add(main.split(" ", 1)[1])

    return {v for v in variants if v}


def main_title_key(raw_title: str) -> str:
    """返回最保守的主规范键（去冠词版本优先）。"""
    vs = title_variants(raw_title)
    if not vs:
        return ""
    # 优先最短的去冠词形式
    return sorted(vs, key=lambda x: (len(x.split()), len(x)))[0]


# ---------------------------------------------------------------------------
# 人名规范化
# ---------------------------------------------------------------------------

_NAME_SUFFIXES = {"jr", "sr", "ii", "iii", "iv", "phd", "md"}


def name_variants(raw_name: str) -> set[str]:
    """人名规范化 + 变体，处理重音、倒装、后缀、中间名缩写。"""
    if not raw_name:
        return set()
    s = str(raw_name)
    s = re.sub(r"\([^)]*\)", " ", s)  # 去角色括号
    s = basic_clean(s)
    if not s:
        return set()

    variants: set[str] = set()
    tokens = s.split()

    # 去掉 Jr./Sr. 等后缀
    while len(tokens) > 1 and tokens[-1] in _NAME_SUFFIXES:
        tokens = tokens[:-1]
    variants.add(" ".join(tokens))

    # "last, first" 倒装：basic_clean 已把逗号变空格，需回原串处理
    if "," in str(raw_name):
        left, right = str(raw_name).split(",", 1)
        a, b = basic_clean(left), basic_clean(right)
        if a and b:
            variants.add(f"{b} {a}")
            variants.add(f"{a} {b}")

    # 去掉中间名/缩写（保留姓 + 名）
    if len(tokens) >= 3:
        variants.add(" ".join(tokens[:1] + tokens[-1:]))  # 姓 名
        variants.add(" ".join(tokens[:2]))                 # 名 中间名
        variants.add(" ".join(tokens[-2:]))

    # 单字母 token 去掉
    if any(len(t) == 1 for t in tokens) and len(tokens) > 2:
        variants.add(" ".join(t for t in tokens if len(t) > 1))

    return {v for v in variants if v and len(v) >= 2}


def surname_key(raw_name: str) -> str:
    """取姓氏键，用于 Amazon 只给出姓氏时（如 Carradine, James, Love）的弱匹配。"""
    s = basic_clean(re.sub(r"\([^)]*\)", " ", str(raw_name)))
    tokens = [t for t in s.split() if t not in _NAME_SUFFIXES]
    return tokens[-1] if tokens else ""


def is_person_like_name(name: str) -> bool:
    """粗略判断是否像人名，过滤 'Various'、'See more'、品牌等。"""
    s = str(name or "").strip()
    if not s or len(s) < 2:
        return False
    low = basic_clean(s)
    if low in {"various", "see more", "various artists", "unknown", "n a", "na"}:
        return False
    # 角色标签残留（如 "Actors Frank Sinatra"），不是人名
    if re.match(r"^(actors?|directors?|writers?|producers?|starring|cast)\s", low):
        return False
    # 含有明显的非人名词
    if re.search(r"\b(brand|store|program|workout|yoga|fitness|exercise|therapist|"
                 r"creator|director of|produced by|written by)\b", low):
        return False
    tokens = low.split()
    if len(tokens) == 1 and len(tokens[0]) < 3:
        return False
    # 至少包含一个长度>=2 的字母 token
    return any(len(t) >= 2 and t.isalpha() for t in tokens)


def split_people(text: str) -> list[str]:
    """拆分逗号/分号分隔的人名，过滤空值与 'See more'。"""
    if not text:
        return []
    # 先按分号，再按逗号；人名中偶尔带 and
    chunks = re.split(r"[;]", str(text))
    out: list[str] = []
    for chunk in chunks:
        for part in re.split(r",\s*(?=[A-Z0-9])", chunk):
            part = re.sub(r"\s+", " ", part).strip(" .;")
            if not part:
                continue
            low = basic_clean(part)
            if low in {"see more", "see less", "read more", "and", "various"}:
                continue
            out.append(part)
    return out
