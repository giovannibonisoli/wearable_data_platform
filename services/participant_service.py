import re
from typing import Dict, List

from database import ParticipantRepository
from database.connection import SqlalchemyConnection
from services.fiscal_code import is_valid_fiscal_code, normalize_fiscal_code
from services.result_enums import AddParticipantsResult, UpdateParticipantResult

MAX_CODE_LENGTH = 64
_CODE_PATTERN = re.compile(r"[\w\-./:#+() ]{1,%d}" % MAX_CODE_LENGTH)


def is_valid_code(code: str) -> bool:
    """Plain short codes only. Fiscal codes are refused: they are personal data."""
    return (
        _CODE_PATTERN.fullmatch(code) is not None
        and not is_valid_fiscal_code(normalize_fiscal_code(code))
    )


class ParticipantService:
    """
    Service for the participant codes of a care provider.

    Every method takes the care_provider_id the caller is allowed to manage;
    participants of other care providers are treated as not found.
    """

    def __init__(self, connection_manager: SqlalchemyConnection):
        self.participant_repo = ParticipantRepository(connection_manager)

    def get_participants(self, care_provider_id: int) -> List[Dict]:
        rows = self.participant_repo.get_with_devices_by_care_provider(care_provider_id)
        with_data = self.participant_repo.get_ids_with_data([p.id for p, _ in rows])
        return [{
            "id": participant.id,
            "code": participant.code,
            "created_at": participant.created_at,
            "has_device": device is not None,
            "has_data": participant.id in with_data,
            # A used code says whose the data is: it can no longer be changed.
            "is_unused": device is None and participant.id not in with_data,
        } for participant, device in rows]

    def add_codes(self, care_provider_id: int, text: str) -> tuple[AddParticipantsResult, Dict]:
        """
        Add the codes in text, one per line. Codes that already exist (ignoring
        case) are skipped and reported; with an invalid line nothing is added.

        Returns the result and {"added": int, "existing": [code], "invalid_lines": [int]}.
        """
        report = {"added": 0, "existing": [], "invalid_lines": []}
        codes: Dict[str, str] = {}  # lowercase -> code, without repetitions
        for number, line in enumerate(text.splitlines(), start=1):
            code = line.strip()
            if not code:
                continue
            if is_valid_code(code):
                codes.setdefault(code.lower(), code)
            else:
                report["invalid_lines"].append(number)

        if report["invalid_lines"]:
            return AddParticipantsResult.INVALID_CODES, report
        if not codes:
            return AddParticipantsResult.NO_CODES, report

        report["existing"] = sorted(
            self.participant_repo.get_existing_codes(care_provider_id, list(codes.values()))
        )
        existing = {code.lower() for code in report["existing"]}
        new_codes = [code for key, code in codes.items() if key not in existing]

        if new_codes and not self.participant_repo.create_many(care_provider_id, new_codes):
            return AddParticipantsResult.ERROR, report
        report["added"] = len(new_codes)
        return AddParticipantsResult.SUCCESS, report

    def rename_code(self, care_provider_id: int, participant_id: int, code: str) -> UpdateParticipantResult:
        """Correct a code that was never used."""
        code = code.strip()
        if not is_valid_code(code):
            return UpdateParticipantResult.INVALID_CODE
        if not self._is_owned(care_provider_id, participant_id):
            return UpdateParticipantResult.NOT_FOUND
        if self.participant_repo.has_device(participant_id) or self.participant_repo.has_data(participant_id):
            return UpdateParticipantResult.IN_USE
        if self.participant_repo.get_existing_codes(care_provider_id, [code], exclude_id=participant_id):
            return UpdateParticipantResult.CODE_EXISTS
        if self.participant_repo.update_code(participant_id, code):
            return UpdateParticipantResult.SUCCESS
        return UpdateParticipantResult.CODE_EXISTS

    def delete_code(self, care_provider_id: int, participant_id: int) -> UpdateParticipantResult:
        """Delete a code that was never used (e.g. entered by mistake)."""
        if not self._is_owned(care_provider_id, participant_id):
            return UpdateParticipantResult.NOT_FOUND
        if self.participant_repo.delete_unused(participant_id):
            return UpdateParticipantResult.SUCCESS
        return UpdateParticipantResult.IN_USE

    def _is_owned(self, care_provider_id: int, participant_id: int) -> bool:
        participant = self.participant_repo.get_by_id(participant_id)
        return participant is not None and participant.care_provider_id == care_provider_id
