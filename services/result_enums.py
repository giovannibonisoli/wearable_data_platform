"""
Result enums for service layer operations.
Used by routes to map outcomes to user-facing messages.
"""
from enum import Enum


class ChangePasswordResult(Enum):
    SUCCESS = "success"
    NO_CURRENT_PASSWORD = "no_current_password"
    ERROR = "error"


class AddDeviceResult(Enum):
    ADDED = "added"
    ALREADY_EXISTS = "already_exists"
    PARTICIPANT_NOT_FOUND = "participant_not_found"
    PARTICIPANT_HAS_DEVICE = "participant_has_device"
    ERROR = "error"


class SendAuthEmailResult(Enum):
    SUCCESS = "success"
    DEVICE_NOT_FOUND = "device_not_found"
    EMAIL_SENDING_ERROR = "email_sending_error"
    ERROR_STORING_PENDING_AUTH = "error_storing_pending_auth"


class AuthGrantResult(Enum):
    SUCCESS = "success"
    MISSING_AUTH_INFO = "missing_auth_info"
    EMAIL_NOT_FOUND = "email_not_found"
    INVALID_AUTH_LINK = "invalid_auth_link"
    ERROR_RETRIEVE_TOKENS = "error_retrieve_tokens"
    ERROR_STATE_UPDATE = "error_state_update"


class CollectorResult(Enum):
    """Result of a Google Health data collection run for one device."""
    SUCCESS = "success"
    UP_TO_DATE = "up_to_date"
    RATE_LIMITED = "rate_limited"
    ERROR = "error"

class AdminCreateCareProviderResult(Enum):
    SUCCESS = "success"
    ERROR = "error"


class AdminRenameCareProviderResult(Enum):
    SUCCESS = "success"
    NAME_EXISTS = "name_exists"
    ERROR = "error"


class AdminCreateStaffUserResult(Enum):
    SUCCESS = "success"
    USERNAME_EXISTS = "username_exists"
    FISCAL_CODE_EXISTS = "fiscal_code_exists"
    INVALID_FISCAL_CODE = "invalid_fiscal_code"
    ERROR = "error"


class AdminResetPasswordResult(Enum):
    SUCCESS = "success"
    NOT_FOUND = "not_found"
    FORBIDDEN = "forbidden"
    ERROR = "error"


class AdminSetCareProviderAdminResult(Enum):
    SUCCESS = "success"
    NOT_FOUND = "not_found"
    ERROR = "error"


class AdminDeactivateStaffUserResult(Enum):
    SUCCESS = "success"
    NOT_FOUND = "not_found"
    FORBIDDEN = "forbidden"
    ERROR = "error"


class AddParticipantsResult(Enum):
    SUCCESS = "success"
    NO_CODES = "no_codes"
    INVALID_CODES = "invalid_codes"
    ERROR = "error"


class UpdateParticipantResult(Enum):
    SUCCESS = "success"
    NOT_FOUND = "not_found"
    INVALID_CODE = "invalid_code"
    CODE_EXISTS = "code_exists"
    IN_USE = "in_use"
    CONFIRMATION_MISMATCH = "confirmation_mismatch"
