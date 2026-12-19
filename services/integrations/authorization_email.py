"""Content of the email asking a participant to authorize data access."""

from html import escape
from urllib.parse import urljoin

from flask_babel import get_locale, gettext as _

from config import CONTACT_EMAIL, CONTACT_NAME, CONTACT_PHONE, GOOGLE_REDIRECT_URI

PROJECT_WEBSITE = "https://www.livelyageing.unimore.it/"
# The public address of the platform is the one Google redirects back to.
PRIVACY_POLICY_URL = urljoin(GOOGLE_REDIRECT_URI, "privacy_policy")


def _requested_data() -> list[str]:
    """Data listed in the email. Keep aligned with GOOGLE_SCOPES in google_health.py."""
    return [
        _("physical activity (for example steps and calories burned)"),
        _("health metrics (for example heart rate and blood oxygen)"),
        _("sleep"),
        _("Google Health profile and settings"),
    ]


def build_authorization_email(care_provider_name: str, auth_url: str) -> tuple[str, str, str]:
    """Return (subject, html, text) of the authorization email.

    The language is the one currently selected in the application, so this
    must be called while handling a request. The HTML and plain-text versions
    share the same translated sentences.
    """
    def intro(project: str) -> str:
        return _("This email is sent as part of the %(project)s research project of the University of Modena and Reggio Emilia (UNIMORE), dedicated to active ageing.", project=project)

    def reason(provider: str) -> str:
        return _("You are receiving this email because %(provider)s has linked this Google account to a wearable device used in the study.", provider=provider)

    def contact(provider: str) -> str:
        return _("Please contact %(provider)s or the project contact person:", provider=provider)

    subject = _("Lively Ageing project (UNIMORE): connecting the wearable device")
    request = _("To collect the data recorded by your wearable, we need authorization to access Google Health:")
    data_use = _("The data is used only for the scientific purposes of the study. The platform can read it but not change it, and does not collect GPS location.")
    how_to = _("How to proceed")
    button_info = _("The button opens the Google page, where you can see the requested permissions and decide whether to grant them.")
    link_info = _("The link opens the Google page, where you can see the requested permissions and decide whether to grant them:")
    button = _("Go to the authorization page")
    withdrawal = _("In accordance with the privacy policy, the patient can withdraw from the study at any time. The authorization to access the data will be revoked and no new data will be collected. On request, the data already collected will be deleted or irreversibly anonymized.")
    questions = _("Doubts or questions?")
    phone = _("Phone")
    regards = _("Kind regards,")
    team = _("The Lively Ageing team")
    university = _("University of Modena and Reggio Emilia")
    website = _("Project website")
    privacy = _("Privacy Policy")

    data = _requested_data()
    data_html = "\n".join(f"  <li>{escape(item)}</li>" for item in data)
    data_text = "\n".join(f"- {item}" for item in data)
    provider_html = escape(care_provider_name)

    html = f"""<!DOCTYPE html>
<html lang="{get_locale()}">
<body style="font-family: Arial, sans-serif; font-size: 16px; line-height: 1.5; color: #222222; max-width: 600px;">
<p>{intro("<strong>Lively Ageing</strong>")}</p>

<p>{reason(f"<strong>{provider_html}</strong>")}</p>

<p>{request}</p>
<ul>
{data_html}
</ul>
<p>{data_use}</p>

<h3>{how_to}</h3>
<p>{button_info}</p>
<p><a href="{escape(auth_url)}" style="display: inline-block; padding: 12px 24px; background-color: #1a5fb4; color: #ffffff; text-decoration: none; border-radius: 4px;">{button}</a></p>
<p>{withdrawal}</p>

<h3>{questions}</h3>
<p>{contact(provider_html)}</p>
<p>{escape(CONTACT_NAME)}<br>
Email: {escape(CONTACT_EMAIL)}<br>
{phone}: {escape(CONTACT_PHONE)}</p>

<p>{regards}<br>
{team}<br>
{university}</p>

<p style="font-size: 14px;"><a href="{escape(PROJECT_WEBSITE)}">{website}</a> | <a href="{escape(PRIVACY_POLICY_URL)}">{privacy}</a></p>
</body>
</html>
"""

    text = f"""{intro("Lively Ageing")}

{reason(care_provider_name)}

{request}

{data_text}

{data_use}

{how_to.upper()}
{link_info}

{auth_url}

{withdrawal}

{questions.upper()}
{contact(care_provider_name)}

{CONTACT_NAME}
Email: {CONTACT_EMAIL}
{phone}: {CONTACT_PHONE}

{regards}
{team}
{university}

{website}: {PROJECT_WEBSITE}
{privacy}: {PRIVACY_POLICY_URL}
"""

    return subject, html, text
