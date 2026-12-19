"""
SQLAlchemy ORM models mapped to PostgreSQL tables.
"""

from extensions import db
from sqlalchemy import TIMESTAMP
from enum import Enum as PyEnum
from datetime import datetime, timezone

class StatusType(PyEnum):
    """Stati per autorizzazione e device."""
    INSERTED = 'INSERTED'
    AUTHORIZED = 'AUTHORIZED'
    NON_ACTIVE = 'NON_ACTIVE'

    def __str__(self):
        return self.value

class UserRole(PyEnum):
    ADMIN = 'ADMIN'
    STAFF = 'STAFF'

    def __str__(self):
        return self.value


class UserModel(db.Model):
    __tablename__ = "users"
    __table_args__ = (
        # Ogni utente ha o credenziali interne (username + password)
        # o un codice fiscale (accesso SPID/CIE tramite Shibboleth).
        db.CheckConstraint(
            "(username IS NOT NULL AND password_hash IS NOT NULL) OR fiscal_code IS NOT NULL",
            name="ck_users_has_login_method",
        ),
    )

    id = db.Column(db.Integer, primary_key=True)
    # Credenziali interne (AUTH_METHOD=local)
    username = db.Column(db.String(255), unique=True, nullable=True)
    password_hash = db.Column(db.Text, nullable=True)
    # Codice fiscale normalizzato: maiuscolo, senza spazi né prefisso TINIT- (AUTH_METHOD=shibboleth)
    fiscal_code = db.Column(db.String(16), unique=True, nullable=True)
    full_name = db.Column(db.String(255), nullable=True)
    role = db.Column(
        db.Enum(UserRole, name='user_role'),
        nullable=False,
        server_default=UserRole.STAFF.value
    )

    created_at = db.Column(db.DateTime, nullable=True, server_default=db.func.now())
    last_login = db.Column(db.DateTime, nullable=True)
    is_active = db.Column(db.Boolean, nullable=False, default=True)


class StaffProfileModel(db.Model):
    __tablename__ = "staff_profiles"

    user_id = db.Column(db.Integer, db.ForeignKey("users.id"), primary_key=True)
    care_provider_id = db.Column(db.Integer, db.ForeignKey("care_providers.id"), nullable=False)
    # Care provider administrator: a STAFF user who can also add staff users
    # (and deactivate plain staff) for their own care provider only.
    # Only the system administrator (role ADMIN) can grant or revoke it.
    is_care_provider_admin = db.Column(
        db.Boolean,
        nullable=False,
        default=False,
        server_default=db.text("false"),
    )


class CareProviderModel(db.Model):
    __tablename__ = "care_providers"

    id = db.Column(db.Integer, primary_key=True)
    full_name = db.Column(db.String(255), nullable=False)
    created_at = db.Column(db.DateTime, nullable=True, server_default=db.func.now())


class ParticipantModel(db.Model):
    """
    Study participant, identified only by the code assigned internally by
    their care provider. No personal data is stored here.

    Every collected measurement references participants.id, so the data of
    one person stays together even after the device is deleted. Anonymizing
    a participant (on withdrawal or at the end of the study) clears both
    care_provider_id and code: only the internal id remains.
    """
    __tablename__ = "participants"
    __table_args__ = (
        db.UniqueConstraint("care_provider_id", "code", name="uq_participants_care_provider_code"),
        # Either both are set (pseudonymized) or both are cleared (anonymized).
        db.CheckConstraint(
            "(care_provider_id IS NULL) = (code IS NULL)",
            name="ck_participants_code_and_care_provider",
        ),
    )

    id = db.Column(db.Integer, primary_key=True)
    care_provider_id = db.Column(db.Integer, db.ForeignKey("care_providers.id"), nullable=True)
    code = db.Column(db.String(64), nullable=True)
    created_at = db.Column(db.DateTime, nullable=True, server_default=db.func.now())


class DeviceModel(db.Model):
    """
    Wearable of a participant (one per participant, never replaced).
    Deleting it removes the Google account link and tokens only:
    the collected data stays attached to the participant.
    """
    __tablename__ = "devices"

    participant_id = db.Column(db.Integer, db.ForeignKey("participants.id"), primary_key=True)
    email_address = db.Column(db.String(255), nullable=False)
    authorization_status = db.Column(
        db.Enum(StatusType, name='status_type'),
        nullable=False,
        server_default=StatusType.INSERTED.value  # ← usa .value, non .name!
    )
    device_type = db.Column(db.String(128), nullable=True)
    created_at = db.Column(db.DateTime, nullable=True, server_default=db.func.now())
    last_synch = db.Column(db.DateTime, nullable=True)
    daily_summaries_checkpoint = db.Column(db.Date, nullable=True)
    intraday_checkpoint = db.Column(db.DateTime, nullable=True)
    sleep_checkpoint = db.Column(db.Date, nullable=True)
    access_token = db.Column(db.Text, nullable=True)
    refresh_token = db.Column(db.Text, nullable=True)


class PendingAuthorizationModel(db.Model):
    __tablename__ = "pending_authorizations"

    id = db.Column(db.Integer, primary_key=True)
    # Authorization of the participant's device: deleted together with the device.
    participant_id = db.Column(db.Integer, db.ForeignKey("devices.participant_id"), nullable=False)
    state = db.Column(db.Text, nullable=False)
    code_verifier = db.Column(db.Text, nullable=False)
    expires_at = db.Column(db.DateTime, nullable=False)
    created_at = db.Column(db.DateTime, nullable=True, server_default=db.func.now())


class DailySummaryModel(db.Model):
    __tablename__ = "daily_summaries"

    participant_id = db.Column(db.Integer, db.ForeignKey("participants.id"), primary_key=True)
    date = db.Column(db.Date, primary_key=True)
    
    steps = db.Column(db.Integer, nullable=True)
    heart_rate = db.Column(db.Float, nullable=True)
    sleep_minutes = db.Column(db.Integer, nullable=True)
    calories = db.Column(db.Float, nullable=True)
    distance = db.Column(db.Float, nullable=True)
    floors = db.Column(db.Integer, nullable=True)
    elevation = db.Column(db.Float, nullable=True)
    active_minutes = db.Column(db.Integer, nullable=True)
    sedentary_minutes = db.Column(db.Integer, nullable=True)
    nutrition_calories = db.Column(db.Float, nullable=True)
    water = db.Column(db.Float, nullable=True)
    weight = db.Column(db.Float, nullable=True)
    bmi = db.Column(db.Float, nullable=True)
    fat = db.Column(db.Float, nullable=True)
    oxygen_saturation = db.Column(db.Float, nullable=True)
    respiratory_rate = db.Column(db.Float, nullable=True)
    temperature = db.Column(db.Float, nullable=True)



class IntradayMetricModel(db.Model):
    __tablename__ = "intraday_metrics"

    participant_id = db.Column(db.Integer, db.ForeignKey("participants.id"), primary_key=True)
    time = db.Column(TIMESTAMP(timezone=True), primary_key=True) 
    heart_rate = db.Column(db.Float, nullable=True)
    steps = db.Column(db.Integer, nullable=True)
    calories = db.Column(db.Float, nullable=True)
    distance = db.Column(db.Float, nullable=True)


class SleepSessionModel(db.Model):
    __tablename__ = "sleep_sessions"

    id = db.Column(db.Integer, primary_key=True)
    participant_id = db.Column(db.Integer, db.ForeignKey("participants.id"), nullable=False)


class SleepLogModel(db.Model):
    __tablename__ = "sleep_logs"

    sleep_session_id = db.Column(db.Integer, db.ForeignKey("sleep_sessions.id"), primary_key=True)
    start_time = db.Column(db.DateTime, primary_key=True)
    end_time = db.Column(db.DateTime, nullable=False)
    is_main_sleep = db.Column(db.Boolean, nullable=False)
    duration = db.Column(db.Integer, nullable=False)
    minutes_asleep = db.Column(db.Integer, nullable=False)
    minutes_awake = db.Column(db.Integer, nullable=False)
    minutes_in_the_bed = db.Column(db.Integer, nullable=False)
    log_type = db.Column(db.String(64), nullable=False)
    type = db.Column(db.String(64), nullable=False)


class SleepLevelModel(db.Model):
    __tablename__ = "sleep_levels"

    sleep_session_id = db.Column(db.Integer, db.ForeignKey("sleep_sessions.id"), primary_key=True)
    time = db.Column(db.DateTime, primary_key=True)
    level = db.Column(db.String(32), nullable=False)
    seconds = db.Column(db.Integer, nullable=False)


class SleepShortLevelModel(db.Model):
    __tablename__ = "sleep_short_levels"

    sleep_session_id = db.Column(db.Integer, db.ForeignKey("sleep_sessions.id"), primary_key=True)
    time = db.Column(db.DateTime, primary_key=True)
    seconds = db.Column(db.Integer, nullable=False)


class BreathingRateIntradayModel(db.Model):
    __tablename__ = "breathing_rate_intraday"
    
    sleep_session_id = db.Column(db.Integer, db.ForeignKey("sleep_sessions.id"), primary_key=True)
    time = db.Column(db.DateTime, primary_key=True)
    breathing_rate = db.Column(db.Float, nullable=False)


class SpO2IntradayModel(db.Model):
    __tablename__ = "spo2_intraday"
    
    sleep_session_id = db.Column(db.Integer, db.ForeignKey("sleep_sessions.id"), primary_key=True)
    time = db.Column(db.DateTime, primary_key=True)
    spo2_value = db.Column(db.Float, nullable=False)


class HRVIntradayModel(db.Model):
    __tablename__ = "hrv_intraday"
    
    sleep_session_id = db.Column(db.Integer, db.ForeignKey("sleep_sessions.id"), primary_key=True)
    time = db.Column(db.DateTime, primary_key=True)
    rmssd = db.Column(db.Float, nullable=False)
    lf = db.Column(db.Float, nullable=True)
    hf = db.Column(db.Float, nullable=True)
    coverage = db.Column(db.Float, nullable=True)


class AuditLogModel(db.Model):
    __tablename__ = "audit_logs"

    id = db.Column(db.BigInteger, primary_key=True)
    actor_id = db.Column(db.Integer, nullable=False)
    actor_role = db.Column(db.String(32), nullable=False)
    action = db.Column(db.String(64), nullable=False)
    resource_type = db.Column(db.String(64), nullable=False)
    resource_id = db.Column(db.Integer, nullable=True)
    details = db.Column(db.JSON, nullable=True)
    ip_address = db.Column(db.String(45), nullable=True)
    user_agent = db.Column(db.String(512), nullable=True)
    outcome = db.Column(db.String(16), nullable=False)
    timestamp = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    previous_hash = db.Column(db.String(64), nullable=True)
