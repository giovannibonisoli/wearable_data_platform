from typing import List, Optional

from database import DeviceRepository, AuthorizationRepository
from database.connection import SqlalchemyConnection
from services.integrations.oauth_provider import (
    create_api_client,
    exchange_code,
    generate_auth_url,
    generate_pkce_pair,
    generate_state,
    revoke_token,
)
from services.integrations.emails import send_email
from services.result_enums import AddDeviceResult, SendAuthEmailResult, AuthGrantResult

import base64
import json


class DeviceService:
    """
    Service for device authorization and basic device info management.

    Encapsulates business logic for handling device authorization flows
    and retrieving device metadata from the Google Health API.
    """

    def __init__(self, connection_manager: SqlalchemyConnection):
        """
        Args:
            connection_manager: Active SqlalchemyConnection instance.
        """
        self.conn = connection_manager
        self.auth_repo = AuthorizationRepository(connection_manager)
        self.device_repo = DeviceRepository(connection_manager)

    def get_devices_by_care_provider(self, care_provider_id: int) -> List[dict]:
        devices = self.device_repo.get_by_care_provider(care_provider_id)

        devices_data = []
        for device in devices:
            devices_data.append({
                "id": device.id,
                "email_address": device.email_address,
                "device_type": device.device_type if device.device_type else "",
                "auth_status": device.authorization_status.value,
                # INSERTED again after having collected data: the refresh token died
                "reauth_required": (
                    device.authorization_status.value == "INSERTED"
                    and any([
                        device.last_synch,
                        device.daily_summaries_checkpoint,
                        device.intraday_checkpoint,
                        device.sleep_checkpoint,
                    ])
                ),
                "is_pending_auth": self.auth_repo.check_exists(device.id),
            })

        return devices_data

    def add_new_device(self, care_provider_id: int, email_address: str) -> AddDeviceResult:
        existing = self.device_repo.get_by_email(email_address)

        if existing:
            return AddDeviceResult.ALREADY_EXISTS

        device_id = self.device_repo.create(
            care_provider_id=care_provider_id,
            email_address=email_address,
        )

        return AddDeviceResult.ADDED if device_id else AddDeviceResult.ERROR

    def update_devices_info_by_care_provider(self, care_provider_id: int) -> List[str]:
        devices = self.device_repo.get_all_authorized_by_care_provider(care_provider_id)

        errors = []
        for device in devices:
            try:
                access_token, refresh_token = self.device_repo.get_tokens(device.id)

                client = create_api_client(
                    access_token=access_token,
                    refresh_token=refresh_token,
                    on_tokens_updated=lambda a, r: self.device_repo.update_tokens(device.id, a, r),
                    on_tokens_revoked=lambda: self.device_repo.mark_reauthorization_required(device.id),
                )

                device_data = client.get_device_info()

                device_result = self.device_repo.update_device_type(device.id, device_data["deviceVersion"])
                last_sync_result = self.device_repo.update_last_synch(device.id, device_data["lastSyncTime"])

                if not device_result or not last_sync_result:
                    errors.append(device.email_address)

            except Exception as e:
                print(e)
                errors.append(device.email_address)

        return errors

    def send_authorization_email(self, device_id: int) -> tuple[str, SendAuthEmailResult]:
        device = self.device_repo.get_by_id(device_id)
        email_address = device.email_address

        state_data = {
            "email_address": email_address,
            "random": generate_state(),
        }
        state = base64.urlsafe_b64encode(json.dumps(state_data).encode()).decode()
        code_verifier, code_challenge = generate_pkce_pair()

        auth_url = generate_auth_url(state, code_challenge)

        provider_label = "Google Health"
        email_subject = f"Autorizzazione {provider_label} - Lively Ageing"

        email_html = f"""
            <html>
            <body>
                <h2>Autorizzazione {provider_label}</h2>
                <p>Ciao,</p>
                <p>Per autorizzare l'accesso ai tuoi dati {provider_label}, clicca sul link qui sotto:</p>
                <p><a href="{auth_url}">Autorizza {provider_label}</a></p>
                <p>Oppure copia e incolla questo link nel tuo browser:</p>
                <p>{auth_url}</p>
                <br>
                <p>Grazie,<br>Team Lively Ageing</p>
            </body>
            </html>
            """

        email_text = f"""
            Autorizzazione {provider_label}

            Ciao,

            Per autorizzare l'accesso ai tuoi dati {provider_label}, copia e incolla questo link nel tuo browser:

            {auth_url}

            Grazie,
            Team Lively Ageing
            """

        if send_email(email_address, email_subject, email_html, email_text):
            if self.auth_repo.store_pending_auth(device_id, state, code_verifier):
                return email_address, SendAuthEmailResult.SUCCESS
            else:
                return email_address, SendAuthEmailResult.ERROR_STORING_PENDING_AUTH
        else:
            return email_address, SendAuthEmailResult.EMAIL_SENDING_ERROR

    def handle_authorization_grant(
        self, code: str, state: str
    ) -> tuple[AuthGrantResult, Optional[str]]:
        """Complete the OAuth flow.

        Always returns ``(result, email_address)``; ``email_address`` is None
        when it could not be determined.
        """
        try:
            state_data = json.loads(base64.urlsafe_b64decode(state.encode()).decode())
            email_address = state_data.get("email_address")
        except Exception:
            return AuthGrantResult.MISSING_AUTH_INFO, None

        if not email_address:
            return AuthGrantResult.EMAIL_NOT_FOUND, None

        pending_auth = self.auth_repo.get_by_state(state)
        if not pending_auth:
            return AuthGrantResult.INVALID_AUTH_LINK, email_address

        access_token, refresh_token = exchange_code(code, pending_auth["code_verifier"])
        if not access_token or not refresh_token:
            return AuthGrantResult.ERROR_RETRIEVE_TOKENS, email_address

        device = self.device_repo.get_by_email(email_address)

        results = [
            self.device_repo.update_tokens(device.id, access_token, refresh_token),
            self.device_repo.update_status(device.id, "AUTHORIZED"),
            self.auth_repo.delete_by_state(state),
        ]

        return (AuthGrantResult.SUCCESS, email_address) if all(results) else (AuthGrantResult.ERROR_STATE_UPDATE, email_address)

    def get_device_for_care_provider(self, device_id: int, care_provider_id: int) -> Optional[dict]:
        """Return basic info for a device, or None if it does not belong to the care provider."""
        device = self.device_repo.get_by_id(device_id)
        if device is None or device.care_provider_id != care_provider_id:
            return None

        return {
            "id": device.id,
            "email_address": device.email_address,
            "device_type": device.device_type or "",
            "auth_status": device.authorization_status.value,
            "last_synch": device.last_synch,
            "daily_summaries_checkpoint": device.daily_summaries_checkpoint,
            "intraday_checkpoint": device.intraday_checkpoint,
            "sleep_checkpoint": device.sleep_checkpoint,
        }

    def delete_device(self, device_id: int, care_provider_id: int) -> bool:
        """Permanently delete a device and all of its collected data.

        Returns False when the device does not exist or belongs to another
        care provider. The OAuth grant is revoked at the provider first (best
        effort), so the participant's account no longer lists the app.
        """
        device = self.device_repo.get_by_id(device_id)
        if device is None or device.care_provider_id != care_provider_id:
            return False

        _, refresh_token = self.device_repo.get_tokens(device_id)
        if refresh_token and not revoke_token(refresh_token):
            print(f"Could not revoke OAuth grant for device {device_id}; deleting it anyway.")

        return self.device_repo.delete_with_data(device_id)

    def rename_device_email(self, device_id: int, new_email: str) -> bool:
        """Rename device email when status is still 'inserted'."""
        existing = self.device_repo.get_by_email(new_email)
        if existing and existing.id != device_id:
            return False
        return self.device_repo.update_email_address(device_id, new_email)
