from typing import List, Optional, Set, Tuple

from sqlalchemy import exists, func, or_
from sqlalchemy.exc import IntegrityError

from database.connection import SqlalchemyConnection
from database.orm_models import (
    BreathingRateIntradayModel,
    DailySummaryModel,
    DeviceModel,
    HRVIntradayModel,
    IntradayMetricModel,
    ParticipantModel,
    PendingAuthorizationModel,
    SleepLevelModel,
    SleepLogModel,
    SleepSessionModel,
    SleepShortLevelModel,
    SpO2IntradayModel,
)

# Tables keyed by sleep_session_id, deleted before their parent sleep sessions.
_SLEEP_CHILD_MODELS = (
    SleepLogModel,
    SleepLevelModel,
    SleepShortLevelModel,
    BreathingRateIntradayModel,
    SpO2IntradayModel,
    HRVIntradayModel,
)

# Collected data keyed by participant_id. New data sources must be added here,
# or has_data() and delete_with_data() will miss them.
_DATA_MODELS = (SleepSessionModel, IntradayMetricModel, DailySummaryModel)


class ParticipantRepository:
    """
    Repository for study participants, known only by the code that their
    care provider assigned to them.
    """

    def __init__(self, connection_manager: SqlalchemyConnection):
        self.db = connection_manager

    def get_by_id(self, participant_id: int) -> Optional[ParticipantModel]:
        return self.db.session.query(ParticipantModel).get(participant_id)

    def get_with_devices_by_care_provider(
        self, care_provider_id: int
    ) -> List[Tuple[ParticipantModel, Optional[DeviceModel]]]:
        """All the participants of a care provider, each with its device (or None)."""
        rows = (
            self.db.session.query(ParticipantModel, DeviceModel)
            .outerjoin(DeviceModel, DeviceModel.participant_id == ParticipantModel.id)
            .filter(ParticipantModel.care_provider_id == care_provider_id)
            .order_by(ParticipantModel.code.asc())
            .all()
        )
        return [(participant, device) for participant, device in rows]

    def get_without_device_by_care_provider(self, care_provider_id: int) -> List[ParticipantModel]:
        """Participants that a device can be linked to."""
        return (
            self.db.session.query(ParticipantModel)
            .outerjoin(DeviceModel, DeviceModel.participant_id == ParticipantModel.id)
            .filter(
                ParticipantModel.care_provider_id == care_provider_id,
                DeviceModel.participant_id.is_(None),
            )
            .order_by(ParticipantModel.code.asc())
            .all()
        )

    def count_by_care_provider(self, care_provider_id: int) -> int:
        return (
            self.db.session.query(ParticipantModel)
            .filter(ParticipantModel.care_provider_id == care_provider_id)
            .count()
        )

    def get_existing_codes(
        self, care_provider_id: int, codes: List[str], exclude_id: Optional[int] = None
    ) -> List[str]:
        """Codes of the care provider equal to one of these, ignoring case."""
        query = self.db.session.query(ParticipantModel.code).filter(
            ParticipantModel.care_provider_id == care_provider_id,
            func.lower(ParticipantModel.code).in_([code.lower() for code in codes]),
        )
        if exclude_id is not None:
            query = query.filter(ParticipantModel.id != exclude_id)
        return [row[0] for row in query.all()]

    def create_many(self, care_provider_id: int, codes: List[str]) -> bool:
        """Add participants, all or none. False if a code already exists."""
        self.db.session.add_all(
            [ParticipantModel(care_provider_id=care_provider_id, code=code) for code in codes]
        )
        return self._commit_unique()

    def update_code(self, participant_id: int, code: str) -> bool:
        """Correct a code. False if not found, anonymized, or the code already exists."""
        participant = self.get_by_id(participant_id)
        if participant is None or participant.code is None:
            return False
        participant.code = code
        return self._commit_unique()

    def has_device(self, participant_id: int) -> bool:
        return self.db.session.query(DeviceModel).get(participant_id) is not None

    def has_data(self, participant_id: int) -> bool:
        """Whether any data was ever collected for this participant."""
        return bool(self.get_ids_with_data([participant_id]))

    def get_ids_with_data(self, participant_ids: List[int]) -> Set[int]:
        """Which of these participants have collected data."""
        rows = (
            self.db.session.query(ParticipantModel.id)
            .filter(
                ParticipantModel.id.in_(participant_ids),
                or_(*[
                    exists().where(model.participant_id == ParticipantModel.id)
                    for model in _DATA_MODELS
                ]),
            )
            .all()
        )
        return {row[0] for row in rows}

    def delete_unused(self, participant_id: int) -> bool:
        """Delete a participant who has no device and no data.

        Nothing else is deleted: if anything still references the participant,
        the foreign keys refuse the deletion and False is returned.
        """
        try:
            deleted = (
                self.db.session.query(ParticipantModel)
                .filter(ParticipantModel.id == participant_id)
                .delete(synchronize_session=False)
            )
            self.db.session.commit()
            return deleted > 0
        except IntegrityError:
            self.db.session.rollback()
            return False

    def anonymize(self, participant_id: int) -> bool:
        """Irreversibly cut the link between the collected data and the person.

        Deletes the device (the Google account is also a link) and clears code
        and care provider. The data stays, grouped by the internal id only.
        """
        session = self.db.session
        try:
            self._delete_device(participant_id)
            updated = (
                session.query(ParticipantModel)
                .filter(ParticipantModel.id == participant_id)
                .update({"care_provider_id": None, "code": None}, synchronize_session=False)
            )
            session.commit()
            return updated > 0
        except Exception:
            session.rollback()
            raise

    def delete_with_data(self, participant_id: int) -> bool:
        """Permanently delete a participant, their device and all their data.

        Runs in a single transaction: either everything is removed or nothing is.
        """
        session = self.db.session
        try:
            sleep_session_ids = (
                session.query(SleepSessionModel.id)
                .filter(SleepSessionModel.participant_id == participant_id)
                .scalar_subquery()
            )
            for model in _SLEEP_CHILD_MODELS:
                session.query(model).filter(
                    model.sleep_session_id.in_(sleep_session_ids)
                ).delete(synchronize_session=False)

            for model in _DATA_MODELS:
                session.query(model).filter(
                    model.participant_id == participant_id
                ).delete(synchronize_session=False)

            self._delete_device(participant_id)
            deleted = (
                session.query(ParticipantModel)
                .filter(ParticipantModel.id == participant_id)
                .delete(synchronize_session=False)
            )
            session.commit()
            return deleted > 0
        except Exception:
            session.rollback()
            raise

    def _delete_device(self, participant_id: int) -> None:
        """Delete the device and its pending authorizations, without committing."""
        for model in (PendingAuthorizationModel, DeviceModel):
            self.db.session.query(model).filter(
                model.participant_id == participant_id
            ).delete(synchronize_session=False)

    def _commit_unique(self) -> bool:
        try:
            self.db.session.commit()
            return True
        except IntegrityError:
            self.db.session.rollback()
            return False
