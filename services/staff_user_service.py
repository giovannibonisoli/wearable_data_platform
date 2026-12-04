from typing import Dict, Any, Optional, List

from database import StaffUserRepository, DeviceRepository
from database.orm_models import UserModel, StaffProfileModel, CareProviderModel, UserRole
from database.connection import SqlalchemyConnection
from services.fiscal_code import normalize_fiscal_code, is_valid_fiscal_code, mask_fiscal_code
from services.result_enums import (
    ChangePasswordResult,
    AdminCreateStaffUserResult,
    AdminResetPasswordResult,
    AdminDeactivateStaffUserResult,
    AdminSetCareProviderAdminResult,
)

class StaffUserService:
    """
    Service for retrieving.
    """
    
    def __init__(self, connection_manager: SqlalchemyConnection):
        """
        Initialize the service with a connection manager.
        
        Args:
            connection_manager: Active SqlalchemyConnection instance
        """
        self.conn = connection_manager
        self.staff_user_repo = StaffUserRepository(connection_manager)
        self.device_repo = DeviceRepository(connection_manager)

    def get_role_for_user(self, user_id: int) -> Optional[str]:
        return self.staff_user_repo.get_role(user_id)

    def check_user(self, username: str, password: str):
        return self.staff_user_repo.verify_credentials(username, password)

    def check_fiscal_code(self, raw_fiscal_code: Optional[str], full_name: Optional[str]) -> Optional[dict]:
        """SPID/CIE login: the fiscal code must belong to a pre-registered active user."""
        fiscal_code = normalize_fiscal_code(raw_fiscal_code)
        if not fiscal_code:
            return None
        return self.staff_user_repo.login_with_fiscal_code(fiscal_code, (full_name or '').strip() or None)

    def is_active_user(self, user_id: int) -> bool:
        return self.staff_user_repo.is_active_user(user_id)

    def get_user_info(self, user_id: int) -> Dict[str, Any]:
        user = self.staff_user_repo.get_by_id(user_id)
        profile = self.conn.session.query(StaffProfileModel).get(user_id)
        care_provider = (
            self.conn.session.query(CareProviderModel).get(profile.care_provider_id)
            if profile else None
        )
        return {
            'id': user_id,
            'username': user.username,
            'full_name': user.full_name,
            'role': user.role.value,
            'created_at': user.created_at,
            'last_login': user.last_login,
            'care_provider_id': profile.care_provider_id if profile else None,
            'care_provider_name': care_provider.full_name if care_provider else None,
            'is_care_provider_admin': bool(profile and profile.is_care_provider_admin),
        }

    def get_care_provider_admin_scope(self, user_id: int) -> Optional[int]:
        """
        Care provider that this user administers, or None if the user is not
        an active care provider administrator. Always read from the database:
        never trust a care provider id coming from the request.
        """
        profile = self.staff_user_repo.get_staff_profile(user_id)
        if profile and profile.is_care_provider_admin:
            return profile.care_provider_id
        return None

    def get_staff_users_by_care_provider(self, care_provider_id: int) -> List[Dict]:
        rows = self.staff_user_repo.get_with_profiles_by_care_provider(care_provider_id)
        return [{
            "id": u.id,
            "username": u.username,
            "fiscal_code_masked": mask_fiscal_code(u.fiscal_code) if u.fiscal_code else None,
            "full_name": u.full_name,
            "role": u.role.value,
            "created_at": u.created_at,
            "last_login": u.last_login,
            "is_active": u.is_active,
            "care_provider_id": care_provider_id,
            "is_care_provider_admin": p.is_care_provider_admin,
        } for u, p in rows]


    def check_and_change_password(self, user_id: int, current_password: str, new_password: str) -> ChangePasswordResult:
        if self.staff_user_repo.verify_password(user_id, current_password):
            if self.staff_user_repo.update_password(user_id, new_password):
                return ChangePasswordResult.SUCCESS
            else:
                return ChangePasswordResult.ERROR
        else:
            return ChangePasswordResult.NO_CURRENT_PASSWORD


    def create_staff_user(self, username: str, full_name: str, password: str, care_provider_id: int,
                          is_care_provider_admin: bool = False) -> AdminCreateStaffUserResult:
        """
        is_care_provider_admin may be True only when the caller is the system
        administrator; care provider administrators always create plain staff.
        """
        if self.staff_user_repo.username_exists(username.strip()):
            return AdminCreateStaffUserResult.USERNAME_EXISTS

        user_id = self.staff_user_repo.create(
            username.strip(), password, full_name.strip() or username.strip(), care_provider_id,
            is_care_provider_admin=is_care_provider_admin,
        )
        if user_id:
            return AdminCreateStaffUserResult.SUCCESS
        return AdminCreateStaffUserResult.ERROR

    def create_staff_user_with_fiscal_code(self, raw_fiscal_code: str, full_name: str, care_provider_id: int,
                                           is_care_provider_admin: bool = False) -> AdminCreateStaffUserResult:
        """Same rule as create_staff_user for is_care_provider_admin."""
        fiscal_code = normalize_fiscal_code(raw_fiscal_code)
        if not is_valid_fiscal_code(fiscal_code):
            return AdminCreateStaffUserResult.INVALID_FISCAL_CODE
        if self.staff_user_repo.fiscal_code_exists(fiscal_code):
            return AdminCreateStaffUserResult.FISCAL_CODE_EXISTS

        user_id = self.staff_user_repo.create_with_fiscal_code(
            fiscal_code, (full_name or '').strip() or None, care_provider_id,
            is_care_provider_admin=is_care_provider_admin,
        )
        if user_id:
            return AdminCreateStaffUserResult.SUCCESS
        return AdminCreateStaffUserResult.ERROR

    def admin_set_care_provider_admin(self, target_user_id: int, value: bool) -> AdminSetCareProviderAdminResult:
        """System administrator only: make a staff user care provider administrator, or revert it."""
        if self.staff_user_repo.get_role(target_user_id) != UserRole.STAFF.value:
            return AdminSetCareProviderAdminResult.NOT_FOUND
        if self.staff_user_repo.set_care_provider_admin(target_user_id, value):
            return AdminSetCareProviderAdminResult.SUCCESS
        return AdminSetCareProviderAdminResult.ERROR

    def care_provider_admin_deactivate_staff_user(self, actor_user_id: int, target_user_id: int) -> AdminDeactivateStaffUserResult:
        """
        Care provider administrator: deactivate a plain staff user of their own
        care provider. Other care provider administrators and themselves are excluded.
        """
        scope = self.get_care_provider_admin_scope(actor_user_id)
        if scope is None or target_user_id == actor_user_id:
            return AdminDeactivateStaffUserResult.FORBIDDEN

        target = self.conn.session.query(StaffProfileModel).get(target_user_id)
        if target is None or target.care_provider_id != scope:
            return AdminDeactivateStaffUserResult.NOT_FOUND
        if target.is_care_provider_admin:
            return AdminDeactivateStaffUserResult.FORBIDDEN

        if self.staff_user_repo.deactivate_staff_user(target_user_id):
            return AdminDeactivateStaffUserResult.SUCCESS
        return AdminDeactivateStaffUserResult.ERROR


    def admin_reset_staff_user_password(self, admin_user_id: int, target_user_id: int, new_password: str) -> AdminResetPasswordResult:
        if target_user_id == admin_user_id:
            return AdminResetPasswordResult.FORBIDDEN

        role = self.staff_user_repo.get_role(target_user_id)

        if role is None:
            return AdminResetPasswordResult.NOT_FOUND
        if role != UserRole.STAFF.value:
            return AdminResetPasswordResult.FORBIDDEN
        if self.staff_user_repo.update_password_for_staff_user(target_user_id, new_password):
            return AdminResetPasswordResult.SUCCESS
        return AdminResetPasswordResult.ERROR

    def admin_deactivate_staff_user(self, admin_user_id: int, target_user_id: int) -> AdminDeactivateStaffUserResult:
        if target_user_id == admin_user_id:
            return AdminDeactivateStaffUserResult.FORBIDDEN
        role = self.staff_user_repo.get_role(target_user_id)
        if role is None:
            return AdminDeactivateStaffUserResult.NOT_FOUND
        if role != UserRole.STAFF.value:
            return AdminDeactivateStaffUserResult.FORBIDDEN
        if self.staff_user_repo.deactivate_staff_user(target_user_id):
            return AdminDeactivateStaffUserResult.SUCCESS
        return AdminDeactivateStaffUserResult.ERROR
