"""Delivery safeguards shared by Live BI email callers."""
from contextlib import ExitStack
import logging
import smtplib
import time


def should_send_bi_email(data_only_refresh, send_email=None):
    flag = str(send_email or "").strip().lower()
    if flag in ("true", "1", "yes"):
        return True
    if flag in ("false", "0", "no"):
        return False
    return not data_only_refresh


def send_with_connection_retry(mail, message):
    """Retry connection/login once, never retry an ambiguous message submission."""
    with ExitStack() as stack:
        for attempt in range(2):
            try:
                connection = stack.enter_context(mail.connect())
                break
            except (smtplib.SMTPServerDisconnected, ConnectionError, TimeoutError):
                if attempt:
                    raise
                logging.warning("Mail server disconnected during connection/login; retrying once")
                time.sleep(1)
        connection.send(message)
