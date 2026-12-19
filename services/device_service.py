from typing import List, Optional

from database import DeviceRepository, AuthorizationRepository, ParticipantRepository
from database.repositories.care_provider_repository import CareProviderRepository
from database.connection import SqlalchemyConnection
from database.orm_models import DeviceModel
from services.integrations.oauth_provider import (
    create_api_client,
    exchange_code,
    generate_auth_url,
    generate_pkce_pair,
    generate_state,
    revoke_token,
)
from services.integrations.authorization_email import build_authorization_email
from services.integrations.emails import send_email
from services.result_enums import AddDeviceResult, SendAuthEmailResult, AuthGrantResult

import base64
import json


def revoke_google_access(device_repo: DeviceRepository, participant_id: int) -> None:
    """Revoke the OAuth grant of a participant's device, if any (best effort)."""
    _, refresh_token = device_repo.get_tokens(participant_id)
    if refresh_token and not revoke_token(refresh_token):
        print(f"Could not revoke OAuth grant for participant {participant_id}; continuing anyway.")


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
        self.participant_repo = ParticipantRepository(connection_manager)
        self.care_provider_repo = CareProviderRepository(connection_manager)

    def _get_owned_device(self, participant_id: int, care_provider_id: int) -> Optional[DeviceModel]:
        """The participant's device, or None if it does not belong to the care provider."""
        participant = self.participant_repo.get_by_id(participant_id)
        if participant is None or participant.care_provider_id != care_provider_id:
            return None
        return self.device_repo.get_by_id(participant_id)

    def get_devices_by_care_provider(self, care_provider_id: int) -> List[dict]:
        rows = self.participant_repo.get_with_devices_by_care_provider(care_provider_id)

        devices_data = []
        for participant, device in rows:
            if device is None:
                continue
            devices_data.append({
                "participant_id": participant.id,
                "participant_code": participant.code,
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
                "is_pending_auth": self.auth_repo.check_exists(device.participant_id),
            })

        return devices_data

    def add_new_device(
        self, care_provider_id: int, participant_id: int, email_address: str
    ) -> AddDeviceResult:
        """Link a new device to one of the care provider's participants."""
        participant = self.participant_repo.get_by_id(participant_id)
        if participant is None or participant.care_provider_id != care_provider_id:
            return AddDeviceResult.PARTICIPANT_NOT_FOUND

        if self.device_repo.get_by_email(email_address):
            return AddDeviceResult.ALREADY_EXISTS

        if self.device_repo.create(participant_id=participant_id, email_address=email_address) is None:
            return AddDeviceResult.PARTICIPANT_HAS_DEVICE
        return AddDeviceResult.ADDED

    def update_devices_info_by_care_provider(self, care_provider_id: int) -> List[str]:
        devices = self.device_repo.get_all_authorized_by_care_provider(care_provider_id)

        errors = []
        for device in devices:
            try:
                access_token, refresh_token = self.device_repo.get_tokens(device.participant_id)

                client = create_api_client(
                    access_token=access_token,
                    refresh_token=refresh_token,
                    on_tokens_updated=lambda a, r: self.device_repo.update_tokens(device.participant_id, a, r),
                    on_tokens_revoked=lambda: self.device_repo.mark_reauthorization_required(device.participant_id),
                )

                device_data = client.get_device_info()

                device_result = self.device_repo.update_device_type(device.participant_id, device_data["deviceVersion"])
                last_sync_result = self.device_repo.update_last_synch(device.participant_id, device_data["lastSyncTime"])

                if not device_result or not last_sync_result:
                    errors.append(device.email_address)

            except Exception as e:
                print(e)
                errors.append(device.email_address)

        return errors

    def send_authorization_email(
        self, participant_id: int, care_provider_id: int
    ) -> tuple[Optional[str], SendAuthEmailResult]:
        device = self._get_owned_device(participant_id, care_provider_id)
        if device is None:
            return None, SendAuthEmailResult.DEVICE_NOT_FOUND
        email_address = device.email_address

        state_data = {
            "email_address": email_address,
            "random": generate_state(),
        }
        state = base64.urlsafe_b64encode(json.dumps(state_data).encode()).decode()
        code_verifier, code_challenge = generate_pkce_pair()

        auth_url = generate_auth_url(state, code_challenge)

        care_provider = self.care_provider_repo.get_by_id(care_provider_id)
        email_subject, email_html, email_text = build_authorization_email(
            care_provider.full_name, auth_url
        )

        if send_email(email_address, email_subject, email_html, email_text):
            if self.auth_repo.store_pending_auth(participant_id, state, code_verifier):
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

        participant_id = pending_auth["participant_id"]

        results = [
            self.device_repo.update_tokens(participant_id, access_token, refresh_token),
            self.device_repo.update_status(participant_id, "AUTHORIZED"),
            self.auth_repo.delete_by_state(state),
        ]

        return (AuthGrantResult.SUCCESS, email_address) if all(results) else (AuthGrantResult.ERROR_STATE_UPDATE, email_address)

    def get_device_for_care_provider(self, participant_id: int, care_provider_id: int) -> Optional[dict]:
        """Return basic info for a device, or None if it does not belong to the care provider."""
        device = self._get_owned_device(participant_id, care_provider_id)
        if device is None:
            return None

        return {
            "participant_id": participant_id,
            "participant_code": self.participant_repo.get_by_id(participant_id).code,
            "email_address": device.email_address,
            "device_type": device.device_type or "",
            "auth_status": device.authorization_status.value,
            "last_synch": device.last_synch,
            "daily_summaries_checkpoint": device.daily_summaries_checkpoint,
            "intraday_checkpoint": device.intraday_checkpoint,
            "sleep_checkpoint": device.sleep_checkpoint,
        }

    def delete_device(self, participant_id: int, care_provider_id: int) -> bool:
        """Delete a participant's device, keeping the data collected so far.

        Returns False when the device does not exist or belongs to another
        care provider. The OAuth grant is revoked at the provider first (best
        effort), so the participant's account no longer lists the app.
        """
        if self._get_owned_device(participant_id, care_provider_id) is None:
            return False

        revoke_google_access(self.device_repo, participant_id)
        return self.device_repo.delete(participant_id)

    def rename_device_email(self, participant_id: int, care_provider_id: int, new_email: str) -> bool:
        """Rename device email when status is still 'inserted'."""
        if self._get_owned_device(participant_id, care_provider_id) is None:
            return False
        existing = self.device_repo.get_by_email(new_email)
        if existing and existing.participant_id != participant_id:
            return False
        if not self.device_repo.update_email_address(participant_id, new_email):
            return False
        # Links already sent to the old address must not authorize this device.
        self.auth_repo.delete_by_participant(participant_id)
        return True
