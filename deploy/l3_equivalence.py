"""Input and score contract for the L3 YES/NO equivalence services."""

import json
import unicodedata


SCORE_KIND = "equivalence_log_odds"
REJECT_LOG_ODDS = -80.0
MAX_PAIR_BYTES = 3000
SYSTEM_PROMPT = ("判断两问是否等价。口语、同义词、语序或小错字可变。语种、任务形式、完整答案相同才答YES。"
                 "时段、边界、主体角色、对象、动作、状态、范围或字段不同就答NO。只答YES或NO。")
MULTILINGUAL_SYSTEM_PROMPT = (
    "判断两问是否等价。允许中英互译或混排改写。只有任务形式、核心事实、时段、边界、主体角色、对象、动作、"
    "状态、范围、字段、答案语言要求和完整答案一致才答YES。任一不同或无法确定就答NO。只答YES或NO。"
)


def cross_lingual_requested(headers):
    return headers.get("X-RouteCache-Cross-Lingual", "").strip().lower() in ("1", "true")


def contains_cross_script_pair(query, document):
    def signature(text):
        han = latin = False
        for char in text:
            name = unicodedata.name(char, "")
            han |= name.startswith(("CJK UNIFIED IDEOGRAPH-", "CJK COMPATIBILITY IDEOGRAPH-"))
            latin |= name.startswith("LATIN ")
            if han and latin:
                break
        return han, latin

    a, b = signature(query), signature(document)
    return (a[0] or b[0]) and (a[1] or b[1])


def render_pair(query: str, document: str, allow_cross_lingual: bool = False) -> str | None:
    # The gateway appends a delimiter even when the document has no evidence.
    query, document = query.rstrip("\r\n"), document.rstrip("\r\n")
    if len(query.encode()) + len(document.encode()) > MAX_PAIR_BYTES:
        return None
    # Escape ChatML control tokens without interpreting user text as instructions.
    pair = json.dumps([query, document], ensure_ascii=False)
    pair = pair.replace("<", r"\u003c").replace(">", r"\u003e")
    multilingual = allow_cross_lingual and contains_cross_script_pair(query, document)
    system = MULTILINGUAL_SYSTEM_PROMPT if multilingual else SYSTEM_PROMPT
    return (f"<|im_start|>system\n{system}<|im_end|>\n"
            f"<|im_start|>user\n{pair}<|im_end|>\n<|im_start|>assistant\n")
