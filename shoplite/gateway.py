"""Stand-in for the company's old card processor. It logs XML, card number included."""

import hashlib
import secrets

from .bus import log_xml

LIMIT = 50_000  # rupees; above this the "bank" declines


def tokenize(number: str, expiry: str, cvv: str, holder: str) -> tuple[str, str]:
    token = "ct_" + secrets.token_hex(8)
    log_xml(
        "legacy-gateway", "tokenize", CardHolder=holder, CardNumber=number,
        Expiry=expiry, CVV=cvv, CardToken=token,
    )  # fmt: skip
    return token, number[-4:]


def charge(card_token: str, amount: int, email: str, ip: str = "10.20.0.5") -> bool:
    ok = amount <= LIMIT
    reference = hashlib.sha256(f"{card_token}:{amount}".encode()).hexdigest()[:12]
    log_xml(
        "legacy-gateway", "charge", CardToken=card_token, Amount=amount, Email=email,
        ClientIP=ip, Result="APPROVED" if ok else "DECLINED", Reference=reference,
    )  # fmt: skip
    return ok
