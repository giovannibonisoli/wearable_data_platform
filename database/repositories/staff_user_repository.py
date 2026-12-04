import bcrypt
from datetime import datetime, UTC
from typing import Optional, List
from database.connection import SqlalchemyConnection
from database.orm_models import UserModel, StaffProfileModel, UserRole


class StaffUserRepository:
    def __init__(self, connection_manager: SqlalchemyConnection):
        self.db = connection_manager

    def verify_credentials(self, username: str, password: str) -> Optional[dict]:
        user = (
            self.db.session.query(UserModel)
            .filter(
                UserModel.username == username,
                UserModel.is_active == True
            )
            .first()
        )
        if not user or user.role not in (UserRole.ADMIN, UserRole.STAFF):
            return None
        if not user.password_hash:  # utente SPID/CIE: nessuna password
            return None
        if bcrypt.checkpw(password.encode('utf-8'), user.password_hash.encode('utf-8')):
            user.last_login = datetime.now(UTC).replace(tzinfo=None)
            self.db.session.commit()
            return {
                'id': user.id,
                'username': user.username,
                'full_name': user.full_name,
                'role': user.role.value,
            }
        return None

    def verify_password(self, user_id: int, password: str) -> bool:
        user = (
            self.db.session.query(UserModel)
            .filter(UserModel.id == user_id, UserModel.is_active == True)
            .first()
        )
        if user and user.password_hash and bcrypt.checkpw(password.encode('utf-8'), user.password_hash.encode('utf-8')):
            return True
        return False

    def login_with_fiscal_code(self, fiscal_code: str, full_name: Optional[str]) -> Optional[dict]:
        """
        Look up an active, pre-registered user by fiscal code (SPID/CIE login).
        Updates last_login and, when the IdP provides it, the full name.
        """
        user = (
            self.db.session.query(UserModel)
            .filter(
                UserModel.fiscal_code == fiscal_code,
                UserModel.is_active == True
            )
            .first()
        )
        if not user or user.role not in (UserRole.ADMIN, UserRole.STAFF):
            return None
        if full_name:
            user.full_name = full_name
        user.last_login = datetime.utcnow()
        self.db.session.commit()
        return {
            'id': user.id,
            'username': user.username,
            'full_name': user.full_name,
            'role': user.role.value,
        }

    def is_active_user(self, user_id: int) -> bool:
        user = self.db.session.query(UserModel).get(user_id)
        return bool(user and user.is_active)

    def fiscal_code_exists(self, fiscal_code: str) -> bool:
        return self.db.session.query(UserModel).filter(UserModel.fiscal_code == fiscal_code).first() is not None

    def create_with_fiscal_code(self, fiscal_code: str, full_name: Optional[str], care_provider_id: int,
                                is_care_provider_admin: bool = False) -> Optional[int]:
        """Pre-register a SPID/CIE staff user: no username, no password."""
        user = UserModel(
            fiscal_code=fiscal_code,
            full_name=full_name,
            role=UserRole.STAFF,
        )
        self.db.session.add(user)
        self.db.session.flush()

        profile = StaffProfileModel(
            user_id=user.id,
            care_provider_id=care_provider_id,
            is_care_provider_admin=is_care_provider_admin,
        )
        self.db.session.add(profile)
        self.db.session.commit()
        return user.id

    def get_staff_profile(self, user_id: int) -> Optional[StaffProfileModel]:
        """Profile of an active STAFF user (None for admins, inactive or unknown users)."""
        return (
            self.db.session.query(StaffProfileModel)
            .join(UserModel, UserModel.id == StaffProfileModel.user_id)
            .filter(
                StaffProfileModel.user_id == user_id,
                UserModel.role == UserRole.STAFF,
                UserModel.is_active == True
            )
            .first()
        )

    def set_care_provider_admin(self, user_id: int, value: bool) -> bool:
        """Grant or revoke the care provider administrator flag of a STAFF user."""
        profile = (
            self.db.session.query(StaffProfileModel)
            .join(UserModel, UserModel.id == StaffProfileModel.user_id)
            .filter(StaffProfileModel.user_id == user_id, UserModel.role == UserRole.STAFF)
            .first()
        )
        if not profile:
            return False
        profile.is_care_provider_admin = value
        self.db.session.commit()
        return True

    def get_with_profiles_by_care_provider(self, care_provider_id: int) -> List[tuple]:
        """(UserModel, StaffProfileModel) pairs of the staff users of a care provider."""
        return (
            self.db.session.query(UserModel, StaffProfileModel)
            .join(StaffProfileModel, UserModel.id == StaffProfileModel.user_id)
            .filter(StaffProfileModel.care_provider_id == care_provider_id)
            .order_by(UserModel.id)
            .all()
        )

    def get_by_id(self, user_id: int) -> Optional[UserModel]:
        return self.db.session.query(UserModel).get(user_id)

    def get_by_care_provider(self, care_provider_id: int) -> List[UserModel]:
        return (
            self.db.session.query(UserModel)
            .join(StaffProfileModel, UserModel.id == StaffProfileModel.user_id)
            .filter(StaffProfileModel.care_provider_id == care_provider_id)
            .all()
        )

    def username_exists(self, username: str) -> bool:
        return self.db.session.query(UserModel).filter(UserModel.username == username).first() is not None

    def get_role(self, user_id: int) -> Optional[str]:
        user = self.db.session.query(UserModel).get(user_id)
        return user.role.value if user else None

    def update_password_for_staff_user(self, user_id: int, new_password: str) -> bool:
        user = (
            self.db.session.query(UserModel)
            .filter(UserModel.id == user_id, UserModel.role == UserRole.STAFF)
            .first()
        )
        if user:
            user.password_hash = bcrypt.hashpw(
                new_password.encode('utf-8'), bcrypt.gensalt()
            ).decode('utf-8')
            self.db.session.commit()
            return True
        return False

    def deactivate_staff_user(self, user_id: int) -> bool:
        user = (
            self.db.session.query(UserModel)
            .filter(UserModel.id == user_id, UserModel.role == UserRole.STAFF)
            .first()
        )
        if user:
            user.is_active = False
            self.db.session.commit()
            return True
        return False

    def update_password(self, user_id: int, new_password: str) -> bool:
        user = self.db.session.query(UserModel).get(user_id)
        if user:
            user.password_hash = bcrypt.hashpw(
                new_password.encode('utf-8'), bcrypt.gensalt()
            ).decode('utf-8')
            self.db.session.commit()
            return True
        return False

    def create(self, username: str, password: str, full_name: str, care_provider_id: int,
               is_care_provider_admin: bool = False) -> Optional[int]:
        password_hash = bcrypt.hashpw(
            password.encode('utf-8'), bcrypt.gensalt()
        ).decode('utf-8')
        
        user = UserModel(
            username=username,
            password_hash=password_hash,
            full_name=full_name,
            role=UserRole.STAFF,
        )
        self.db.session.add(user)
        self.db.session.flush()

        profile = StaffProfileModel(
            user_id=user.id,
            care_provider_id=care_provider_id,
            is_care_provider_admin=is_care_provider_admin,
        )
        self.db.session.add(profile)
        self.db.session.commit()
        return user.id

    def deactivate(self, user_id: int) -> bool:
        user = self.db.session.query(UserModel).get(user_id)
        if user:
            user.is_active = False
            self.db.session.commit()
            return True
        return False

    def activate(self, user_id: int) -> bool:
        user = self.db.session.query(UserModel).get(user_id)
        if user:
            user.is_active = True
            self.db.session.commit()
            return True
        return False