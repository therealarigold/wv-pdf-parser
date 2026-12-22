"""📞 Phone order: charge a client's card while they are on the phone (Ari 12/22). Used only by the portal's phone-order.js.

  GET  /phone-order-config  -> {app_id, location_id}  (both public values; Square's card fields need them)
  POST /phone-order-charge  {id, token, key}          -> charges the order's total
  POST /phone-order-check   {id}                      -> asks Square what happened to a charge that never got its answer

The card number NEVER reaches us: Square's own fields on the page take it and hand over a one-time code (token).
The amount comes from the database (phone_order_charge_begin, called with the staff member's own sign-in, so the database
checks who they are), never from the page. One key = one charge: a retry with the same key can not charge twice.
Nothing here is used by the website orders, the payment links or their webhook.
"""
import json, re, time, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone

import engagement_mailer as em

_PUBLIC_KEY = "sb_publishable_X1nUMQ4GQfiPj-AsVvigwQ_7g3d4i95"      # the same public key every portal page carries
_CONFIG = {}
_UUID = re.compile(r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
_KEY = re.compile(r"^[A-Za-z0-9-]{8,45}$")

# Square's refusal codes in words Ari can read to the client
_SAY = {
    "CVV_FAILURE": "The 3-digit code on the back is wrong.",
    "VERIFY_CVV_FAILURE": "The 3-digit code on the back is wrong.",
    "ADDRESS_VERIFICATION_FAILURE": "The ZIP code does not match the card's billing address.",
    "INVALID_POSTAL_CODE": "The ZIP code does not match the card's billing address.",
    "INSUFFICIENT_FUNDS": "The card does not have enough money available.",
    "CARD_EXPIRED": "The card is expired.",
    "INVALID_EXPIRATION": "The expiration date is wrong.",
    "BAD_EXPIRATION": "The expiration date is wrong.",
    "INVALID_CARD": "The card number is not valid.",
    "PAN_FAILURE": "The card number is not valid.",
    "TRANSACTION_LIMIT": "The amount is over the card's limit.",
    "PAYMENT_LIMIT_EXCEEDED": "The amount is over the limit.",
    "CARD_DECLINED_VERIFICATION_REQUIRED": "The bank wants the client to approve it themselves. Send them the payment link instead.",
    "MANUALLY_ENTERED_PAYMENT_NOT_SUPPORTED": "This card can not be charged over the phone. Send them the payment link instead.",
    "GENERIC_DECLINE": "The bank said no and gave no reason. They can call the number on the card, or use another card.",
    "CARD_DECLINED": "The bank said no. They can call the number on the card, or use another card.",
}


class SquareError(Exception):
    def __init__(self, status, errors):
        self.status, self.errors = status, errors or []
        self.code = str((self.errors[0] if self.errors else {}).get("code") or "")
        super().__init__(f"HTTP {status} {self.code}")

    def words(self):
        return _SAY.get(self.code) or "Square did not accept the card" + (f" ({self.code.replace('_', ' ').lower()})." if self.code else ".")


def _square(method, path, body=None, timeout=20):
    """One call to Square. SquareError = Square answered no; any other exception = we do not know what happened."""
    req = urllib.request.Request(em.SQ_API + path, data=json.dumps(body).encode() if body is not None else None, method=method,
                                 headers={"Authorization": "Bearer " + em._env("SQUARE_ACCESS_TOKEN"), "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as ex:
        try: errs = json.loads(ex.read() or b"{}").get("errors")
        except Exception: errs = None
        if ex.code >= 500 or ex.code == 429:
            raise RuntimeError(f"Square HTTP {ex.code}")
        raise SquareError(ex.code, errs)


def _staff_rpc(auth, name, args):
    """A database call as the signed-in staff member: the database checks their role."""
    req = urllib.request.Request(f"{em.SB_URL}/rest/v1/rpc/{name}", data=json.dumps(args).encode(), method="POST",
                                 headers={"apikey": _PUBLIC_KEY, "Authorization": auth, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return json.loads(r.read() or b"null")
    except urllib.error.HTTPError as ex:
        try: msg = json.loads(ex.read() or b"{}").get("message")
        except Exception: msg = None
        raise PermissionError(msg or f"The portal did not accept this (HTTP {ex.code}).")


def config():
    """The public application id + location for Square's card fields (asked once, from Square itself)."""
    if not em._env("SQUARE_ACCESS_TOKEN"):
        return {"error": "Square is not connected on the server."}
    if not _CONFIG:
        try:
            app = em._env("SQUARE_APPLICATION_ID") or _square("POST", "/oauth2/token/status", {}).get("client_id")
            loc = em._square_location()
        except Exception as ex:
            print(f"[phone order] config: {str(ex)[:150]}", flush=True)
            return {"error": "Square did not answer. Try again, or send the payment link."}
        if not app:
            return {"error": "The server needs the Square application ID (SQUARE_APPLICATION_ID)."}
        _CONFIG.update({"app_id": app, "location_id": loc})
    return dict(_CONFIG, test=em._env("ENG_LIVE") != "1")


def _cents(total):
    return int(round(float(total) * 100)) if em._env("ENG_LIVE") == "1" else 100      # test mode = $1, like the payment links


def _record(eng_id, p):
    """Tell the database a payment went through (safe to repeat: the same payment counts once)."""
    amount = ((p.get("amount_money") or {}).get("amount") or 0) / 100.0
    method = "Square card"
    card = (p.get("card_details") or {}).get("card") or {}
    label = (str(card.get("card_brand") or "Card").replace("_", " ").title() + " ending " + str(card.get("last_4"))) if card.get("last_4") else None
    if em._env("ENG_LIVE") != "1" and amount <= 1.0:
        full = em._rpc("phone_order_total", {"p_id": eng_id})
        amount, method = float(full or amount), "Square TEST ($1 paid)"
    r = em._rpc("phone_order_paid", {"p_id": eng_id, "p_amount": amount, "p_ref": p["id"], "p_receipt": p.get("receipt_url"),
                                     "p_card": label, "p_method": method}) or {}
    print(f"[phone order] {eng_id} paid {amount} ({p['id']}) -> {json.dumps(r)[:120]}", flush=True)
    return {"paid": True, "amount": amount, "card": label, "receipt": p.get("receipt_url"), "signed": bool(r.get("signed"))}


def _find_payment(eng_id, since):
    """The completed payment that carries this order's id, or None when Square has none."""
    try: start = datetime.fromisoformat(str(since).replace("Z", "+00:00"))
    except Exception: start = datetime.now(timezone.utc) - timedelta(days=2)
    q = {"begin_time": (start - timedelta(minutes=5)).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
         "location_id": em._square_location(), "limit": "100"}
    for _ in range(10):
        r = _square("GET", "/v2/payments?" + urllib.parse.urlencode(q))
        for p in r.get("payments") or []:
            if p.get("reference_id") == eng_id and p.get("status") == "COMPLETED":
                return p
        if not r.get("cursor"):
            return None
        q["cursor"] = r["cursor"]
    raise RuntimeError("too many payments to look through")


def _resolve(eng_id, since):
    """An earlier charge without an answer: paid -> record it; surely not paid -> free the order for a new try."""
    try:
        p = _find_payment(eng_id, since)
    except Exception as ex:
        print(f"[phone order] check {eng_id}: {str(ex)[:150]}", flush=True)
        return {"unknown": True, "error": "Square is not answering yet. Do not type the card again - press Check in a minute."}
    if p:
        return _record(eng_id, p)
    try: age = (datetime.now(timezone.utc) - datetime.fromisoformat(str(since).replace("Z", "+00:00"))).total_seconds()
    except Exception: age = 0
    if age < 90:      # Square may still be working on it
        return {"unknown": True, "error": "Square has not finished yet. Do not type the card again - press Check in a minute."}
    em._rpc("phone_order_charge_clear", {"p_id": eng_id, "p_note": "Square has no payment for the earlier try"})
    return {"paid": False, "error": "The card was NOT charged. You can try again."}


def charge(auth, body):
    eng_id, token, key = str(body.get("id") or ""), str(body.get("token") or ""), str(body.get("key") or "")
    if not _UUID.match(eng_id) or not _KEY.match(key) or not (4 < len(token) < 2000):
        return {"error": "The card fields did not come through. Please type the card again."}
    if not em._env("SQUARE_ACCESS_TOKEN"):
        return {"error": "Square is not connected on the server."}
    try:
        e = _staff_rpc(auth, "phone_order_charge_begin", {"p_id": eng_id, "p_key": key})
    except PermissionError as ex:
        return {"error": str(ex)}
    except Exception as ex:
        print(f"[phone order] begin {eng_id}: {str(ex)[:150]}", flush=True)
        return {"error": "The portal did not answer. The card was NOT charged. Please try again."}
    if e.get("already"):
        return {"paid": True, "already": True, "amount": (e.get("prepaid") or {}).get("amount"), "card": (e.get("prepaid") or {}).get("card")}
    if e.get("unresolved"):
        r = _resolve(eng_id, e.get("since"))
        if not r.get("paid") and not r.get("unknown"):
            r["error"] = "The earlier try was NOT charged. Please type the card again."
        return r
    n = int(e.get("liens") or 0)
    try:
        pay = {"source_id": token, "idempotency_key": key, "amount_money": {"amount": _cents(e["total"]), "currency": "USD"},
               "autocomplete": True, "location_id": em._square_location(), "reference_id": eng_id,
               "note": f"Title search fee - {n} certificate{'' if n == 1 else 's'} - {e.get('name') or ''} (bidder {e.get('bidder') or ''}) - {e.get('certificates') or ''}"[:500],
               "customer_details": {"customer_initiated": True, "seller_keyed_in": True}}
    except Exception:           # the location lookup failed: nothing was sent to Square yet
        em._rpc("phone_order_charge_clear", {"p_id": eng_id, "p_note": "Square did not answer (before charging)"})
        return {"error": "Square did not answer. The card was NOT charged. Please try again."}
    p, last = None, None
    for attempt in range(2):    # the SAME key both times: Square answers the second one with the first one's result
        try:
            p = _square("POST", "/v2/payments", pay).get("payment") or {}
            break
        except SquareError as ex:
            print(f"[phone order] {eng_id} refused: {ex}", flush=True)
            em._rpc("phone_order_charge_clear", {"p_id": eng_id, "p_note": ex.words()})
            return {"paid": False, "declined": True, "error": ex.words() + " Nothing was charged."}
        except Exception as ex:
            last = ex
            if attempt == 0: time.sleep(1.5)
    if p is None or p.get("status") not in ("COMPLETED", "FAILED", "CANCELED"):
        print(f"[phone order] {eng_id} no clear answer: {str(last)[:150]} {(p or {}).get('status')}", flush=True)
        return {"unknown": True, "error": "Square's answer did not come back. Do NOT type the card again - press Check."}
    if p["status"] != "COMPLETED":
        em._rpc("phone_order_charge_clear", {"p_id": eng_id, "p_note": "Square: " + p["status"].lower()})
        return {"paid": False, "declined": True, "error": "The card did not go through. Nothing was charged."}
    try:
        return _record(eng_id, p)
    except Exception as ex:     # charged, but the portal did not hear it: Square's webhook records it (same payment = once)
        print(f"[phone order] {eng_id} CHARGED ({p.get('id')}) but not recorded yet: {str(ex)[:150]}", flush=True)
        return {"unknown": True, "error": "The card WAS charged, but the portal has not marked it yet. Do NOT charge again - press Check."}


def check(auth, body):
    eng_id = str(body.get("id") or "")
    if not _UUID.match(eng_id):
        return {"error": "Order not found."}
    try:
        # any key: when a charge is open this answers 'unresolved'; when none is open, it is freed again right below
        e = _staff_rpc(auth, "phone_order_charge_begin", {"p_id": eng_id, "p_key": "check-" + str(int(time.time()))})
    except PermissionError as ex:
        return {"error": str(ex)}
    except Exception:
        return {"unknown": True, "error": "The portal did not answer. Press Check again in a minute."}
    if e.get("already"):
        return {"paid": True, "already": True, "amount": (e.get("prepaid") or {}).get("amount"), "card": (e.get("prepaid") or {}).get("card")}
    if e.get("unresolved"):
        return _resolve(eng_id, e.get("since"))
    em._rpc("phone_order_charge_clear", {"p_id": eng_id, "p_note": "checked: no open card payment"})
    return {"paid": False, "error": "The card was NOT charged. You can try again."}


def webhook_payment(p):
    """Square's webhook, the backup: a completed payment that carries a phone order's id. True = it was one of ours."""
    ref = str(p.get("reference_id") or "")
    if not _UUID.match(ref) or p.get("status") != "COMPLETED":
        return False
    return bool(_record(ref, p))


def handle(path, auth, raw):
    if path == "/phone-order-config":
        return config()
    try: body = json.loads(raw or b"{}")
    except Exception: return {"error": "Bad request"}
    return charge(auth, body) if path == "/phone-order-charge" else check(auth, body)
