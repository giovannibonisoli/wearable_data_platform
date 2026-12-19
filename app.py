from config import (
    APP_PREFIX,
    AUTH_METHOD,
    DEBUG,
    HOST,
    PORT,
    SECRET_KEY,
    SESSION_COOKIE_SECURE,
    SESSION_LIFETIME_HOURS,
    SHIB_FISCAL_CODE_HEADERS,
    SHIB_GIVEN_NAME_HEADERS,
    SHIB_HANDLER_URL,
    SHIB_SESSION_HEADER,
    SHIB_SURNAME_HEADERS,
    DISPLAY_TIMEZONE,
    SQLALCHEMY_DATABASE_URI,
    SQLALCHEMY_ENGINE_OPTIONS,
    SQLALCHEMY_TRACK_MODIFICATIONS,
)
from urllib.parse import quote
from werkzeug.middleware.proxy_fix import ProxyFix

from logging.handlers import RotatingFileHandler
from functools import wraps
from flask import Flask, abort, logging, render_template, request, redirect, session, url_for, flash, g, jsonify, Response

from flask_login import current_user, login_user, logout_user, login_required
from flask_login import LoginManager, UserMixin
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from flask_babel import Babel, get_locale, gettext
from werkzeug.exceptions import HTTPException

from database import ConnectionManager
from extensions import db, migrate
from services import DeviceService, DeviceStatisticsService, ParticipantService, StaffUserService, CareProviderService
from services.audit_service import AuditService
from services.device_statistics_service import VITAL_METRICS
from services.result_enums import (
    ChangePasswordResult,
    AddDeviceResult,
    SendAuthEmailResult,
    AuthGrantResult,
    AdminCreateStaffUserResult,
    AdminResetPasswordResult,
    AdminDeactivateStaffUserResult,
    AdminSetCareProviderAdminResult,
    AdminCreateCareProviderResult,
    AdminRenameCareProviderResult,
    AddParticipantsResult,
    UpdateParticipantResult,
)

import os
import calendar
import logging
import time

class PrefixMiddleware:
    def __init__(self, wsgi_app, prefix=''):
        self.wsgi_app = wsgi_app
        self.prefix = prefix.rstrip('/')

    def __call__(self, environ, start_response):
        if self.prefix:
            environ['SCRIPT_NAME'] = self.prefix
            path = environ.get('PATH_INFO', '')
            if path == self.prefix or path.startswith(self.prefix + '/'):
                environ['PATH_INFO'] = path[len(self.prefix):] or '/'
        return self.wsgi_app(environ, start_response)


# Initialize Flask app
app = Flask(__name__, static_folder='static')

if APP_PREFIX:
    app.wsgi_app = PrefixMiddleware(app.wsgi_app, prefix=APP_PREFIX)
    app.config['SESSION_COOKIE_PATH'] = APP_PREFIX

if AUTH_METHOD == 'shibboleth':
    # Behind Apache: trust its X-Forwarded-Proto/For so that external URLs
    # (the Shibboleth login target) are https and audit logs get the client IP.
    app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_for=1)

app.secret_key = SECRET_KEY
app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(hours=SESSION_LIFETIME_HOURS)
app.config['SESSION_COOKIE_SECURE'] = SESSION_COOKIE_SECURE
app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'

app.config["SQLALCHEMY_DATABASE_URI"] = SQLALCHEMY_DATABASE_URI
app.config["SQLALCHEMY_ENGINE_OPTIONS"] = SQLALCHEMY_ENGINE_OPTIONS
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = SQLALCHEMY_TRACK_MODIFICATIONS
db.init_app(app)
migrate.init_app(app, db)

import database.orm_models  # noqa: F401  — register models for Flask-Migrate

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LOG_FILE = os.path.join(BASE_DIR, 'app.log')
# Basic logging configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s: %(message)s [in %(pathname)s:%(lineno)d]',
    handlers=[
        logging.StreamHandler(),  # Log on console
        logging.FileHandler(LOG_FILE, mode='w')  # Log on a file
    ]
)

# Language settings
LANGUAGES = {
    'en': 'English',
    'it': 'Italiano',
    'es': 'Español'
}

DEFAULT_LANGUAGE = 'it'

# Initialize Babel
babel = Babel()

def get_locale():
    """Get the best language for the user."""
    # First try to get language from the session
    if 'language' in session:
        return session['language']
    # Then try to get it from the user's browser settings
    return request.accept_languages.best_match(LANGUAGES.keys(), DEFAULT_LANGUAGE)

# Configure Babel
app.config['BABEL_DEFAULT_LOCALE'] = DEFAULT_LANGUAGE
app.config['BABEL_TRANSLATION_DIRECTORIES'] = 'translations'
babel.init_app(app, locale_selector=get_locale)

@app.context_processor
def inject_globals():
    """Make common variables available to all templates."""
    def home_url():
        if session.get('role') == 'ADMIN':
            return url_for('admin_care_providers')
        return url_for('home')

    def is_care_provider_admin():
        """For the menu only (routes check with care_provider_admin_required).
        Queried at most once per request, and only for STAFF users."""
        if '_cp_admin_menu' not in g:
            scope = None
            if current_user.is_authenticated and session.get('role') == 'STAFF':
                with ConnectionManager() as conn:
                    scope = StaffUserService(conn).get_care_provider_admin_scope(int(current_user.id))
            g._cp_admin_menu = scope is not None
        return g._cp_admin_menu

    return {
        'LANGUAGES': LANGUAGES,
        'get_locale': lambda: str(get_locale()),
        'current_language': lambda: session.get('language', DEFAULT_LANGUAGE),
        'home_url': home_url,
        'auth_method': AUTH_METHOD,
        'is_care_provider_admin': is_care_provider_admin,
    }

# Configurar Flask-Login
login_manager = LoginManager()
login_manager.init_app(app)
login_manager.login_view = 'login'  # Route for starting session


# User Model
class User(UserMixin):
    def __init__(self, id, role=None):
        self.id = id
        self.role = role

# Load user
@login_manager.user_loader
def load_user(user_id):
    # Checked on every request: a user deactivated by the admin loses access
    # immediately, not only when the session expires. The role is read here too,
    # and require_login copies it into the session.
    try:
        uid = int(user_id)
    except (TypeError, ValueError):
        return None
    with ConnectionManager() as conn:
        staff_user_service = StaffUserService(conn)
        if not staff_user_service.is_active_user(uid):
            return None
        role = staff_user_service.get_role_for_user(uid)
    return User(user_id, role)


def _start_session(user_data, display_name):
    """Open a new Flask session for the user, keeping only the chosen language."""
    language = session.get('language')
    session.clear()
    if language:
        session['language'] = language

    login_user(User(user_data['id'], user_data['role']))
    session.permanent = True
    session['login_at'] = int(time.time())  # see _session_expired
    session['user_id'] = user_data['id']
    session['username'] = display_name
    session['role'] = user_data['role']


def _session_expired():
    """
    True when SESSION_LIFETIME_HOURS have passed since the login. Checked here
    because Flask renews the cookie on every request, so its own expiration
    only covers inactivity.
    """
    login_at = session.get('login_at')
    return login_at is None or time.time() - login_at >= SESSION_LIFETIME_HOURS * 3600


def _end_session(reason):
    """Log the logout, close the session and return the redirect to the login page."""
    user_id = int(current_user.id)
    with ConnectionManager() as conn:
        AuditService(conn).log_event(
            actor_id=user_id,
            actor_role=session.get('role', 'UNKNOWN'),
            action='LOGOUT',
            resource_type='session',
            resource_id=user_id,
            outcome='success',
            details={'method': reason},
            ip_address=request.remote_addr,
            user_agent=request.headers.get('User-Agent')
        )

    logout_user()
    for k in ('user_id', 'username', 'role', 'login_at'):
        session.pop(k, None)
    if AUTH_METHOD == 'shibboleth':
        # Also end the Shibboleth SP session, otherwise the next click on
        # "login" would silently reopen the app with the same identity.
        return redirect(_shib_logout_url())
    return redirect(url_for('login'))


def admin_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if not current_user.is_authenticated:
            return redirect(url_for('login'))
        if session.get('role') != 'ADMIN':
            flash(gettext('Access denied.'), 'danger')
            return redirect(url_for('home'))
        return view(*args, **kwargs)
    return wrapped


def staff_user_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if not current_user.is_authenticated:
            return redirect(url_for('login'))
        if session.get('role') != 'STAFF':
            flash(gettext('This area is only available to staff user accounts.'), 'info')
            return redirect(url_for('admin_care_providers'))
        return view(*args, **kwargs)
    return wrapped


def care_provider_admin_required(view):
    """
    Allow only active care provider administrators (STAFF users with the flag).
    The care provider they administer is read from the database on every
    request and exposed as g.care_provider_admin_scope: routes must use it,
    never a care provider id taken from the URL or the form.
    """
    @wraps(view)
    def wrapped(*args, **kwargs):
        if not current_user.is_authenticated:
            return redirect(url_for('login'))
        with ConnectionManager() as conn:
            scope = StaffUserService(conn).get_care_provider_admin_scope(int(current_user.id))
        if scope is None:
            flash(gettext('Access denied.'), 'danger')
            return redirect(url_for('root'))
        g.care_provider_admin_scope = scope
        return view(*args, **kwargs)
    return wrapped


def audit_log(action, resource_type):
    def decorator(view):
        @wraps(view)
        def wrapped(*args, **kwargs):
            result = view(*args, **kwargs)

            if not current_user.is_authenticated:
                return result

            actor_id = int(current_user.id)
            actor_role = session.get('role', 'UNKNOWN')
            resource_id = kwargs.get('participant_id') or kwargs.get('care_provider_id') or kwargs.get('user_id')

            outcome = 'success'
            if hasattr(result, 'status_code'):
                outcome = 'success' if result.status_code < 400 else 'failure'

            details = {
                'path': request.path,
                'method': request.method
            }

            with ConnectionManager() as conn:
                audit_service = AuditService(conn)
                audit_service.log_event(
                    actor_id=actor_id,
                    actor_role=actor_role,
                    action=action,
                    resource_type=resource_type,
                    resource_id=resource_id,
                    outcome=outcome,
                    details=details,
                    ip_address=request.remote_addr,
                    user_agent=request.headers.get('User-Agent')
                )

            return result
        return wrapped
    return decorator


@app.route('/login', methods=['GET', 'POST'])
def login():
    if current_user.is_authenticated:
        if session.get('role') == 'ADMIN':
            return redirect(url_for('admin_care_providers'))
        return redirect(url_for('home'))

    if request.method == 'POST':
        # Password login exists only where AUTH_METHOD=local.
        if AUTH_METHOD != 'local':
            abort(404)
        username = request.form['username']
        password = request.form['password']
        
        with ConnectionManager() as conn:
            staff_user_service = StaffUserService(conn)
            user_data = staff_user_service.check_user(username, password)

            if user_data:
                _start_session(user_data, user_data['username'])

                with ConnectionManager() as conn:
                    audit_service = AuditService(conn)
                    audit_service.log_event(
                        actor_id=user_data['id'],
                        actor_role=user_data['role'],
                        action='LOGIN',
                        resource_type='session',
                        resource_id=user_data['id'],
                        outcome='success',
                        details={'username': username},
                        ip_address=request.remote_addr,
                        user_agent=request.headers.get('User-Agent')
                    )

                name = user_data["full_name"] or username
                flash(gettext('Welcome, %(name)s!', name=name), 'success')
                if user_data['role'] == 'ADMIN':
                    return redirect(url_for('admin_care_providers'))
                return redirect(url_for('home'))
            else:
                with ConnectionManager() as conn:
                    audit_service = AuditService(conn)
                    audit_service.log_event(
                        actor_id=0,
                        actor_role='UNKNOWN',
                        action='LOGIN',
                        resource_type='session',
                        outcome='failure',
                        details={'username': username, 'reason': 'invalid_credentials'},
                        ip_address=request.remote_addr,
                        user_agent=request.headers.get('User-Agent')
                    )
                flash(gettext('Incorrect username or password.'), 'danger')
    
    return render_template('login.html')


def _shib_header(names):
    """
    First non-empty attribute among the given header names.
    Werkzeug decodes headers as latin-1, while mod_shib sends UTF-8: re-decode.
    Multi-valued attributes are separated by ';': keep the first value.
    """
    for name in names:
        value = request.headers.get(name)
        if not value:
            continue
        try:
            value = value.encode('latin-1').decode('utf-8')
        except UnicodeError:
            pass
        value = value.split(';')[0].strip()
        if value:
            return value
    return None


def _shib_logout_url():
    """Ends the local Shibboleth SP session, then comes back to the login page."""
    target = url_for('login', _external=True)
    return f"{SHIB_HANDLER_URL}/Logout?return={quote(target, safe='')}"


def _log_login_event(user_id, role, outcome, details):
    with ConnectionManager() as conn:
        AuditService(conn).log_event(
            actor_id=user_id or 0,
            actor_role=role or 'UNKNOWN',
            action='LOGIN',
            resource_type='session',
            resource_id=user_id,
            outcome=outcome,
            details=details,
            ip_address=request.remote_addr,
            user_agent=request.headers.get('User-Agent')
        )


@app.route('/auth/shibboleth')
def shib_login():
    """
    SPID/CIE login. Apache (mod_shib) authenticates the user with the UNIMORE
    IdP and passes the attributes as headers; Flask only decides whether that
    person is authorized (pre-registered fiscal code) and opens its own session.
    """
    # Without mod_shib in front, these headers could be forged by anyone.
    if AUTH_METHOD != 'shibboleth':
        abort(404)

    if current_user.is_authenticated:
        return redirect(url_for('root'))

    # No Shibboleth session yet: send the user to the IdP, then back here.
    if not request.headers.get(SHIB_SESSION_HEADER):
        target = url_for('shib_login', _external=True)
        return redirect(f"{SHIB_HANDLER_URL}/Login?target={quote(target, safe='')}")

    fiscal_code = _shib_header(SHIB_FISCAL_CODE_HEADERS)
    given_name = _shib_header(SHIB_GIVEN_NAME_HEADERS)
    surname = _shib_header(SHIB_SURNAME_HEADERS)
    full_name = ' '.join(p for p in (given_name, surname) if p) or None

    user_data = None
    if fiscal_code:
        with ConnectionManager() as conn:
            user_data = StaffUserService(conn).check_fiscal_code(fiscal_code, full_name)

    if not user_data:
        # The fiscal code is not logged on purpose (personal data).
        reason = 'not_authorized' if fiscal_code else 'missing_fiscal_code'
        _log_login_event(None, None, 'failure', {'method': 'shibboleth', 'reason': reason})
        if fiscal_code:
            flash(gettext('Your account is not authorized to access this platform.'), 'danger')
        else:
            flash(gettext('The identity provider did not send your fiscal code.'), 'danger')
        # Drop the SP session so the user can retry with another identity.
        return redirect(_shib_logout_url())

    _start_session(user_data, user_data['full_name'] or user_data['username'] or '')

    _log_login_event(user_data['id'], user_data['role'], 'success', {'method': 'shibboleth'})

    flash(gettext('Welcome, %(name)s!', name=session['username']), 'success')
    if user_data['role'] == 'ADMIN':
        return redirect(url_for('admin_care_providers'))
    return redirect(url_for('home'))


# Logout path
@app.route('/logout')
@login_required
def logout():
    return _end_session('user_initiated')


@app.before_request
def require_login():
    public_endpoints = [
        'root',
        'privacy_policy',
        'terms_of_service',
        'login',
        'shib_login',
        'callback',
        'change_language',
        'static'
    ]

    if not current_user.is_authenticated and request.endpoint not in public_endpoints:
        return redirect(url_for('login'))

    if not current_user.is_authenticated:
        return

    # Public endpoints are skipped: the Google callback must never be
    # interrupted, and they only lead to protected pages, checked here.
    # Logout ends the session anyway.
    if request.endpoint not in public_endpoints + ['logout'] and _session_expired():
        response = _end_session('session_expired')
        flash(gettext('Your session has expired. Please log in again.'), 'info')
        return response

    # A role changed in the database applies from the next request.
    if session.get('role') != current_user.role:
        session['role'] = current_user.role

# Route: Public Landing Page 
@app.route('/')
def root():
    """
    Public landing page for Google OAuth verification and visitors,
    or redirect to dashboard if already authenticated.
    """
    if current_user.is_authenticated:
        if session.get('role') == 'ADMIN':
            return redirect(url_for('admin_care_providers'))
        return redirect(url_for('home'))
    return render_template('landing.html')

# Route: Privacy Policy
@app.route('/privacy_policy')
def privacy_policy():
    return render_template('privacy_policy.html')


# Route: Terms of Service
@app.route('/terms_of_service')
def terms_of_service():
    return render_template('terms_of_service.html')


@app.route('/user_profile_info')
@login_required
def user_profile_info():
    try:
        with ConnectionManager() as conn:
            staff_user_service = StaffUserService(conn)
            user_id = int(current_user.id)
            user_info = staff_user_service.get_user_info(user_id)
             
            return render_template('user_profile_info.html', user=user_info)
    except Exception as e:
        app.logger.error(f"Error: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/settings')
@login_required
def user_settings():
    # Only password change for now: SPID/CIE users have no password.
    if AUTH_METHOD != 'local':
        abort(404)
    return render_template('user_settings.html')


@app.route('/change_password', methods=['POST'])
@login_required
def change_password():
    # SPID/CIE users have no password.
    if AUTH_METHOD != 'local':
        abort(404)

    current_password = request.form['current_password']
    new_password = request.form['new_password']
    confirm_password = request.form['confirm_password']

    if new_password == confirm_password:
        user_id = int(current_user.id)

        if len(new_password) >= 8:
            with ConnectionManager() as conn:
                staff_user_service = StaffUserService(conn)
                result = staff_user_service.check_and_change_password(user_id, current_password, new_password)

                audit_service = AuditService(conn)
                outcome = 'failure'
                reason = None

                if result == ChangePasswordResult.SUCCESS:
                    flash(gettext('Password changed successfully.'), 'success')
                    outcome = 'success'
                elif result == ChangePasswordResult.NO_CURRENT_PASSWORD:
                    flash(gettext('The current password is wrong.'), 'danger')
                    reason = 'invalid_current_password'
                else:
                    flash(gettext('Password change failed.'), 'danger')
                    reason = 'unknown_error'

                audit_service.log_event(
                    actor_id=user_id,
                    actor_role=session.get('role', 'UNKNOWN'),
                    action='PASSWORD_CHANGE',
                    resource_type='user',
                    resource_id=user_id,
                    outcome=outcome,
                    details={'reason': reason},
                    ip_address=request.remote_addr,
                    user_agent=request.headers.get('User-Agent')
                )
        else:
            flash(gettext('The new password must be at least 8 characters.'), 'danger')
    else:
        flash(gettext('Passwords do not match.'), 'danger')

    return redirect(url_for('user_settings'))


@app.route('/home')
@login_required
@staff_user_required
def home():
    try:
        with ConnectionManager() as conn:
            staff_user_service = StaffUserService(conn)
            care_provider_service = CareProviderService(conn)
            device_service = DeviceService(conn)
 
            user_id = int(current_user.id)
            user_info = staff_user_service.get_user_info(user_id)
 
            care_provider_id = user_info['care_provider_id']
            care_provider = care_provider_service.get_care_provider_by_id(care_provider_id)
 
            devices = device_service.get_devices_by_care_provider(care_provider_id)
            device_count = len(devices) if devices else 0
 
        return render_template(
            "home.html",
            user_info=user_info,
            care_provider=care_provider,
            device_count=device_count
        )
    except Exception as e:
        app.logger.error(f"Error loading home page: {e}")
        flash(gettext('Error loading the home page.'), 'danger')
        return redirect(url_for('login'))


import json
VIDEO_TUTORIALS_FILE = os.path.join(BASE_DIR, 'data', 'video_tutorials.json')


def load_video_tutorials(locale=None, context=None):
    """Load video tutorials from external JSON file and localize descriptions."""
    try:
        with open(VIDEO_TUTORIALS_FILE, 'r', encoding='utf-8') as f:
            videos = json.load(f)
    except FileNotFoundError:
        app.logger.warning(f"Video tutorials file not found: {VIDEO_TUTORIALS_FILE}")
        return {}
    except json.JSONDecodeError as e:
        app.logger.error(f"Invalid JSON in video tutorials file: {e}")
        return {}

    if locale is None:
        locale = get_locale()

    localized_videos = {}
    for video in videos:
        video_context = video.get('context', '')
        if context and video_context != context and video_context:
            continue
        topic = video.get('topic')
        if topic:
            localized_videos[topic] = {
                'id': video['id'],
                'title': video.get('title', {}).get(locale, video.get('title', {}).get('en', '')),
                'description': video.get('description', {}).get(locale, video.get('description', {}).get('en', '')),
                'youtube_id': video['youtube_id'],
                'context': video_context,
            }
    return localized_videos


@app.route('/video_tutorials')
@login_required
@staff_user_required
def video_tutorials():
    """
    Display list of video tutorials for staff users.
    The list is loaded from video_tutorials.json file.
    """
    videos_dict = load_video_tutorials(get_locale())
    videos = list(videos_dict.values())
    return render_template(
        'video_tutorials.html',
        videos=videos,
    )


@app.route('/video_tutorials/<int:video_id>')
@login_required
@staff_user_required
def video_tutorial_detail(video_id):
    """
    Display a single video tutorial.
    """
    videos_dict = load_video_tutorials(get_locale())
    videos = list(videos_dict.values())
    video = next((v for v in videos if v['id'] == video_id), None)
    
    if not video:
        flash(gettext('Video not found.'), 'warning')
        return redirect(url_for('video_tutorials'))
    
    return render_template(
        'video_tutorial_detail.html',
        video=video,
    )


@app.route('/device_list')
@login_required
@staff_user_required
def device_list():
    """
    Display all devices for the logged-in user.
    """

    with ConnectionManager() as conn:
        device_service = DeviceService(conn)
        device_stats_service = DeviceStatisticsService(conn)
        staff_user_service = StaffUserService(conn)

        try:
            user_id = int(current_user.id)
            user_info = staff_user_service.get_user_info(user_id)
            devices_data = device_service.get_devices_by_care_provider(user_info['care_provider_id'])
            
            
            final_devices_data = []
            for device_data in devices_data:

                data_reception_status = 'no_data'
                data_reception_details = {}
                device_usage_details = {}

                if device_data["auth_status"] == 'INSERTED' and device_data["is_pending_auth"]:
                    device_data["auth_status"] = "pending_auth_request"

                elif device_data["auth_status"] == 'INSERTED' and device_data["reauth_required"]:
                   device_data["auth_status"] = "REAUTH_REQUIRED"
                    
                elif device_data["auth_status"] == 'AUTHORIZED':
                    data_reception_status, data_reception_details = device_stats_service.get_device_sync_data(device_data["participant_id"])
                    device_usage_details = device_stats_service.get_last_device_usage_statistics(device_data["participant_id"], timedelta(days=7))


                final_devices_data.append({
                        "participant_id": device_data["participant_id"],
                        "participant_code": device_data["participant_code"],
                        "email_address": device_data["email_address"],
                        "auth_status": device_data["auth_status"],
                        "device_type": device_data["device_type"],
                        "data_reception_status": data_reception_status,
                        "data_reception_details": data_reception_details,
                        "device_usage_details": device_usage_details
                    })
                
            return render_template('device_list.html', devices=final_devices_data,
                                   linkable_participants=ParticipantService(conn).get_linkable_participants(user_info['care_provider_id']),
                                   tutorial_videos=load_video_tutorials(get_locale(), 'device_list'))
                
        except Exception as e:
            app.logger.error(f"Error retrieving devices: {e}")
            import traceback
            traceback.print_exc()
            return jsonify({'error': str(e)}), 500



DEVICE_DETAIL_SECTIONS = ('data_collection', 'vitals', 'sleep')
HEATMAP_RANGE_DAYS = (7, 14, 30)
# Date range of the vital signs chart and of the sleep trend
CHART_DEFAULT_RANGE_DAYS = 7   # default: from 7 days before today, to today
CHART_MAX_RANGE_MONTHS = 2     # longest selectable range


def _shift_months(day, months):
    """Same day `months` calendar months later (negative: earlier), clamped to the month's length."""
    month_index = day.year * 12 + day.month - 1 + months
    year, month = divmod(month_index, 12)
    month += 1
    return day.replace(year=year, month=month, day=min(day.day, calendar.monthrange(year, month)[1]))


def _chart_date_range(start_arg, end_arg, today):
    """
    Validated (start, end, adjusted) for a chart's From/To filter.

    Defaults: end = today, start = CHART_DEFAULT_RANGE_DAYS earlier. Dates
    after today are moved back to today and a start after the end is moved to
    the end. The range is at most CHART_MAX_RANGE_MONTHS: the page corrects the
    date the user edited last (static/js/date_range_form.js); here, as a
    fallback, the start date is corrected.
    `adjusted` tells whether a date given by the user had to be changed.
    """
    def parse(value):
        try:
            return datetime.strptime(value or '', '%Y-%m-%d').date()
        except ValueError:
            return None

    end_given, start_given = parse(end_arg), parse(start_arg)
    end = min(end_given or today, today)
    start = start_given or (end - timedelta(days=CHART_DEFAULT_RANGE_DAYS))
    start = min(start, end)
    start = max(start, _shift_months(end, -CHART_MAX_RANGE_MONTHS))
    adjusted = (end_given is not None and end != end_given) or (start_given is not None and start != start_given)
    return start, end, adjusted


def _render_device_detail(participant_id, section):
    """Load the device of a participant of the current staff user's care provider and render one detail section."""
    context = {}

    with ConnectionManager() as conn:
        staff_user_service = StaffUserService(conn)
        device_service = DeviceService(conn)

        user_info = staff_user_service.get_user_info(int(current_user.id))
        device = device_service.get_device_for_care_provider(participant_id, user_info['care_provider_id'])

        if device is None:
            abort(404)

        if section == 'data_collection':
            days = request.args.get('days', type=int)
            if days not in HEATMAP_RANGE_DAYS:
                days = HEATMAP_RANGE_DAYS[0]
            stats_service = DeviceStatisticsService(conn)
            context['coverage'] = stats_service.get_hourly_coverage(participant_id, days)
            # Same alerts as the device list badges; only meaningful for authorized devices
            context['collection_alerts'] = (
                stats_service.get_collection_alerts(participant_id) if device['auth_status'] == 'AUTHORIZED' else None
            )
            context['coverage_days'] = days
            context['coverage_range_options'] = HEATMAP_RANGE_DAYS

        elif section == 'vitals':
            metric = request.args.get('metric')
            if metric not in VITAL_METRICS:
                metric = VITAL_METRICS[0]
            today = DeviceStatisticsService.today()
            start_date, end_date, adjusted = _chart_date_range(request.args.get('start'), request.args.get('end'), today)
            # Corrected here, or already corrected in the browser before submitting.
            context['range_adjusted'] = adjusted or request.args.get('adjusted') == '1'

            stats_service = DeviceStatisticsService(conn)
            # res: chart resolution (validated by the service; invalid -> default)
            context['series'] = stats_service.get_vital_series(
                participant_id, metric, start_date, end_date, resolution=request.args.get('res')
            )

            # Summary card: fixed to the 7 days ending on the last sync day, independent
            # of the chart's date controls.
            if device['last_synch']:
                summary_end = min(DeviceStatisticsService._utc_to_display(device['last_synch']).date(), today)
            else:
                summary_end = today
            context['summary_series'] = stats_service.get_vital_series(
                participant_id, metric, summary_end - timedelta(days=6), summary_end
            )
            context['vital_metrics'] = VITAL_METRICS
            context['today'] = today
            context['max_range_months'] = CHART_MAX_RANGE_MONTHS

        elif section == 'sleep':
            today = DeviceStatisticsService.today()
            start_date, end_date, adjusted = _chart_date_range(request.args.get('start'), request.args.get('end'), today)
            context['range_adjusted'] = adjusted or request.args.get('adjusted') == '1'

            # Top card: the night clicked in the trend (?night=YYYY-MM-DD), otherwise
            # the last sleep session (most recent night with stage data)
            try:
                night = min(datetime.strptime(request.args.get('night', ''), '%Y-%m-%d').date(), today)
            except ValueError:
                night = None

            stats_service = DeviceStatisticsService(conn)
            context['sleep_night'] = stats_service.get_sleep_night(participant_id, night)
            context['night_selected'] = night is not None
            # Trend: the From/To range chosen by the user
            context['sleep_trend'] = stats_service.get_sleep_trend(
                participant_id, (end_date - start_date).days + 1, end_day=end_date
            )
            context['today'] = today
            context['max_range_months'] = CHART_MAX_RANGE_MONTHS

    return render_template(f'device_detail/{section}.html', device=device, active_section=section, **context)


@app.route('/devices/<int:participant_id>')
@login_required
@staff_user_required
def device_detail(participant_id):
    return redirect(url_for('device_detail_section', participant_id=participant_id, section=DEVICE_DETAIL_SECTIONS[0]))


@app.route('/devices/<int:participant_id>/<section>')
@login_required
@staff_user_required
def device_detail_section(participant_id, section):
    if section not in DEVICE_DETAIL_SECTIONS:
        abort(404)
    return _render_device_detail(participant_id, section)


@app.route('/add_device', methods=['POST'])
@login_required
@staff_user_required
@audit_log('CREATE', 'device')
def add_device():
    """
    Add a new device for the logged-in user.
    """
    try:
        
        email_address = request.form['emailAddress'].strip()
        participant_id = request.form.get('participant_id', type=int)
        
        with ConnectionManager() as conn:
            staff_user_service = StaffUserService(conn)
            device_service = DeviceService(conn)

            user_id = int(current_user.id)
            user_info = staff_user_service.get_user_info(user_id)
            care_provider_id = user_info['care_provider_id']
            
            result = device_service.add_new_device(care_provider_id, participant_id, email_address)
            

            if result == AddDeviceResult.ALREADY_EXISTS:
                flash(gettext('This device is already registered.'), 'warning')
            elif result == AddDeviceResult.ADDED:
                flash(gettext('Device added successfully.'), 'success')
            elif result == AddDeviceResult.PARTICIPANT_NOT_FOUND:
                flash(gettext('Choose a participant code from the list.'), 'danger')
            elif result == AddDeviceResult.PARTICIPANT_HAS_DEVICE:
                flash(gettext('This participant already has a device.'), 'warning')
            else:
                flash(gettext('Error adding device.'), 'danger')
                
    except Exception as e:
        app.logger.error(f"Error adding device: {e}")
        flash(gettext('An error occurred.'), 'danger')
    
    return redirect(url_for('device_list'))


@app.route('/update_devices_info')
@login_required
@staff_user_required
def update_devices_info():
    """
    Fetch device information from the Google Health API and update database.
    This retrieves device type and last sync time automatically.
    """

    with ConnectionManager() as conn:
        staff_user_service = StaffUserService(conn)
        device_service = DeviceService(conn)

        user_id = int(current_user.id)
        user_info = staff_user_service.get_user_info(user_id)
        care_provider_id = user_info['care_provider_id']

        errors = device_service.update_devices_info_by_care_provider(care_provider_id)

        if len(errors) > 0:
            app.logger.error(f"Could not update the info of {len(errors)} devices")
            flash(gettext('Error updating device info for: %(devices)s', devices=', '.join(errors)), 'danger')
        else:
            app.logger.info(f"Info regarding all the devices have been successfully updated")
            flash(gettext('Device information updated successfully for all devices.'), 'success')

    return redirect(url_for('device_list'))


@app.route('/send_auth_request', methods=['POST'])
@login_required
@staff_user_required
def send_auth_request():
    """Generate authorization url and send it by email"""
    participant_id = request.form.get('participant_id', type=int)

    with ConnectionManager() as conn:
        device_service = DeviceService(conn)

        user_info = StaffUserService(conn).get_user_info(int(current_user.id))
        email_address, result = device_service.send_authorization_email(participant_id, user_info['care_provider_id'])

        if result == SendAuthEmailResult.DEVICE_NOT_FOUND:
            abort(404)

        if result == SendAuthEmailResult.SUCCESS:
            app.logger.info(f"Authorization request successfully sent for participant {participant_id}")
            return render_template('auth_email_sent_confirmation.html', email_address=email_address)

        elif result == SendAuthEmailResult.EMAIL_SENDING_ERROR:
            app.logger.error(f"Error sending authorization request for participant {participant_id}")
            flash(gettext('Error sending device. Please try again.'), 'danger')
        else:
            app.logger.error(f"Error storing authorization request in db for participant {participant_id}")
            flash(gettext('Error storing authorization request.'), 'danger')

    return redirect(url_for('device_list'))


# Callback to handle authorization confirmation
@app.route('/callback')
def callback():
    """
    Handle the callback from the Google Health API after the user authorizes the app.
    """
    app.logger.info("Callback route accessed")


    code = request.args.get('code')
    state = request.args.get('state')

    if not code or not state:
        app.logger.error("Missing code or state parameter")
        flash(gettext('Error: Missing authorization information.'), 'danger')
        return redirect(url_for('device_list'))

    with ConnectionManager() as conn:
        try:
            device_service = DeviceService(conn)
            message, email_address = device_service.handle_authorization_grant(code, state)

            if message == AuthGrantResult.MISSING_AUTH_INFO:
                app.logger.error("No code or state found")
                flash(gettext('Error: Missing authorization information.'), 'danger')
                return redirect(url_for('device_list'))

            elif message == AuthGrantResult.EMAIL_NOT_FOUND:
                app.logger.error("No email found")
                flash(gettext('Email not found.'), 'danger')
                return redirect(url_for('device_list'))

            elif message == AuthGrantResult.INVALID_AUTH_LINK:
                app.logger.error("No pending authorization found or expired")
                flash(gettext('Error: Authorization link expired. Please request a new one.'), 'danger')
                return redirect(url_for('device_list'))

            elif message == AuthGrantResult.ERROR_RETRIEVE_TOKENS:
                app.logger.error("Error while retrieving tokens")
                flash(gettext('Error: Authorization link expired. Please request a new one.'), 'danger')
                return redirect(url_for('device_list'))

            elif message == AuthGrantResult.ERROR_STATE_UPDATE:
                app.logger.error("Error while updating state")
                flash(gettext('Error: Authorization link expired. Please request a new one.'), 'danger')
                return redirect(url_for('device_list'))

            else:
                app.logger.info("Authorization obtained!")
                return render_template('auth_confirmation.html',
                                        email_address=email_address,
                                        success=True,
                                        link_date=datetime.now().strftime('%d/%m/%Y %H:%M'))

        except Exception as e:
            app.logger.error(f"Unexpected error: {e}")
            return render_template('auth_confirmation.html',
                                    success=False,
                                    error=str(e),
                                    link_date=datetime.now().strftime('%d/%m/%Y %H:%M'))


@app.route('/delete_device/<int:participant_id>', methods=['POST'])
@login_required
@staff_user_required
@audit_log('DELETE', 'device')
def delete_device(participant_id):
    """Delete a participant's device, keeping the data collected so far."""
    try:
        with ConnectionManager() as conn:
            staff_user_service = StaffUserService(conn)
            device_service = DeviceService(conn)

            user_info = staff_user_service.get_user_info(int(current_user.id))
            if not device_service.delete_device(participant_id, user_info['care_provider_id']):
                abort(404)

        app.logger.info(f"Device of participant {participant_id} deleted, data kept.")
        flash(gettext('Device deleted. The data collected so far has been kept.'), 'success')
    except HTTPException:
        raise
    except Exception as e:
        app.logger.error(f"Error deleting device of participant {participant_id}: {e}")
        flash(gettext('Error while deleting the device.'), 'danger')

    return redirect(url_for('device_list'))


@app.route('/rename_device_email/<int:participant_id>', methods=['POST'])
@login_required
@staff_user_required
@audit_log('UPDATE', 'device')
def rename_device_email(participant_id):
    """Rename the email address of an inserted (not yet authorized) device."""
    new_email = (request.form.get('newEmailAddress') or '').strip()

    if not new_email:
        flash(gettext('Email address is required.'), 'danger')
        return redirect(url_for('device_list'))

    try:
        with ConnectionManager() as conn:
            device_service = DeviceService(conn)
            user_info = StaffUserService(conn).get_user_info(int(current_user.id))
            result = device_service.rename_device_email(participant_id, user_info['care_provider_id'], new_email)

            if result:
                app.logger.info(f"Device email renamed for participant {participant_id}.")
                flash(gettext('Email address updated successfully.'), 'success')
            else:
                app.logger.error(f"Failed to rename device email for participant {participant_id}.")
                flash(gettext('Error updating email address.'), 'danger')

    except Exception as e:
        app.logger.error(f"Error renaming device email: {e}")
        flash(gettext('An error occurred.'), 'danger')

    return redirect(url_for('device_list'))


@app.route('/admin/care_providers', methods=['GET'])
@login_required
@admin_required
def admin_care_providers():
    with ConnectionManager() as conn:
        care_provider_service = CareProviderService(conn)
        care_providers = care_provider_service.get_all_care_providers()

    return render_template('admin_care_providers.html', care_providers=care_providers)


@app.route('/admin/care_providers/add', methods=['POST'])
@login_required
@admin_required
@audit_log('CREATE', 'care_provider')
def admin_add_care_provider():
    full_name = (request.form.get('full_name') or '').strip()

    with ConnectionManager() as conn:
        care_provider_service = CareProviderService(conn)
        result = care_provider_service.create_care_provider(full_name)

    if result == AdminCreateCareProviderResult.SUCCESS:
        flash(gettext('Care provider created.'), 'success')
    else:
        flash(gettext('Could not create care provider.'), 'danger')

    return redirect(url_for('admin_care_providers'))


@app.route('/admin/<int:care_provider_id>/rename', methods=['POST'])
@login_required
@admin_required
@audit_log('UPDATE', 'care_provider')
def admin_rename_care_provider(care_provider_id):
    full_name = (request.form.get('full_name') or '').strip()
 
    if not full_name:
        flash(gettext('Full name is required.'), 'danger')
        return redirect(url_for('admin_care_providers'))
 
    with ConnectionManager() as conn:
        care_provider_service = CareProviderService(conn)
        result = care_provider_service.rename_care_provider(care_provider_id, full_name)
 
    if result == AdminRenameCareProviderResult.SUCCESS:
        flash(gettext('Care provider renamed.'), 'success')
    elif result == AdminRenameCareProviderResult.NAME_EXISTS:
        flash(gettext('A care provider with that name already exists.'), 'warning')
    else:
        flash(gettext('Could not rename care provider.'), 'danger')
 
    return redirect(url_for('admin_care_providers'))


@app.route('/admin/<int:care_provider_id>/staff_users', methods=['GET'])
@login_required
@admin_required
def admin_staff_users(care_provider_id):
    with ConnectionManager() as conn:
        staff_user_service = StaffUserService(conn)
        staff_users = staff_user_service.get_staff_users_by_care_provider(care_provider_id)
 
    return render_template(
        'admin_staff_users.html',
        staff_users=staff_users,
        current_care_provider_id=care_provider_id,
    )

@app.route('/admin/<int:care_provider_id>/staff_users/add', methods=['POST'])
@login_required
@admin_required
@audit_log('CREATE', 'staff_user')
def admin_add_staff_user(care_provider_id):
    # Only the system administrator chooses the role of a new user.
    is_cp_admin = request.form.get('role') == 'care_provider_admin'
    _create_staff_user_from_form(care_provider_id, is_care_provider_admin=is_cp_admin)
    return redirect(url_for('admin_staff_users', care_provider_id=care_provider_id))


@app.route('/admin/<int:care_provider_id>/staff_users/<int:user_id>/set_role', methods=['POST'])
@login_required
@admin_required
@audit_log('ROLE_CHANGE', 'staff_user')
def admin_set_staff_user_role(care_provider_id, user_id):
    """Promote a staff user to care provider administrator, or back to plain staff."""
    role = request.form.get('role')
    if role not in ('staff', 'care_provider_admin'):
        abort(400)

    with ConnectionManager() as conn:
        result = StaffUserService(conn).admin_set_care_provider_admin(
            user_id, role == 'care_provider_admin'
        )

    if result == AdminSetCareProviderAdminResult.SUCCESS:
        flash(gettext('Role updated.'), 'success')
    elif result == AdminSetCareProviderAdminResult.NOT_FOUND:
        flash(gettext('User not found.'), 'danger')
    else:
        flash(gettext('Role update failed.'), 'danger')

    return redirect(url_for('admin_staff_users', care_provider_id=care_provider_id))


def _create_staff_user_from_form(care_provider_id, is_care_provider_admin):
    """
    Create a staff user of care_provider_id from the submitted add-user form
    and flash the outcome. Shared by the system administrator and the care
    provider administrator routes; the caller decides care_provider_id and
    is_care_provider_admin, never the form.

    AUTH_METHOD=local: username + password.
    AUTH_METHOD=shibboleth: the fiscal code is pre-registered and the user
    signs in later through the IdP. The full name is optional and is
    overwritten with the IdP value at the first login.
    """
    full_name = (request.form.get('full_name') or '').strip()

    if AUTH_METHOD == 'shibboleth':
        fiscal_code = request.form.get('fiscal_code') or ''
        with ConnectionManager() as conn:
            result = StaffUserService(conn).create_staff_user_with_fiscal_code(
                fiscal_code, full_name, care_provider_id,
                is_care_provider_admin=is_care_provider_admin,
            )
    else:
        username = (request.form.get('username') or '').strip()
        password = request.form.get('password') or ''
        confirm = request.form.get('confirm_password') or ''

        if not username:
            flash(gettext('Username is required.'), 'danger')
            return
        if password != confirm:
            flash(gettext('Passwords do not match.'), 'danger')
            return
        if len(password) < 8:
            flash(gettext('The password must be at least 8 characters.'), 'danger')
            return

        with ConnectionManager() as conn:
            result = StaffUserService(conn).create_staff_user(
                username, full_name, password, care_provider_id,
                is_care_provider_admin=is_care_provider_admin,
            )

    if result == AdminCreateStaffUserResult.SUCCESS:
        flash(gettext('Staff user created.'), 'success')
    elif result == AdminCreateStaffUserResult.USERNAME_EXISTS:
        flash(gettext('That username is already taken.'), 'warning')
    elif result == AdminCreateStaffUserResult.INVALID_FISCAL_CODE:
        flash(gettext('The fiscal code is not valid.'), 'danger')
    elif result == AdminCreateStaffUserResult.FISCAL_CODE_EXISTS:
        flash(gettext('A user with that fiscal code already exists.'), 'warning')
    else:
        flash(gettext('Could not create staff user.'), 'danger')


# -----------------------------------------------------------------------------
# Care provider administrator ("Amministratore ASP"): users of their own ASP.
# The care provider is always g.care_provider_admin_scope, never from the URL.
# -----------------------------------------------------------------------------
@app.route('/care_provider/staff_users', methods=['GET'])
@login_required
@care_provider_admin_required
def care_provider_staff_users():
    care_provider_id = g.care_provider_admin_scope
    with ConnectionManager() as conn:
        staff_users = StaffUserService(conn).get_staff_users_by_care_provider(care_provider_id)
        care_provider = CareProviderService(conn).get_care_provider_by_id(care_provider_id)

    return render_template(
        'care_provider_staff_users.html',
        staff_users=staff_users,
        care_provider_name=care_provider['full_name'],
        current_user_id=int(current_user.id),
    )


@app.route('/care_provider/staff_users/add', methods=['POST'])
@login_required
@care_provider_admin_required
@audit_log('CREATE', 'staff_user')
def care_provider_add_staff_user():
    # Always a plain staff user: only the system administrator assigns roles.
    _create_staff_user_from_form(g.care_provider_admin_scope, is_care_provider_admin=False)
    return redirect(url_for('care_provider_staff_users'))


@app.route('/care_provider/staff_users/<int:user_id>/deactivate', methods=['POST'])
@login_required
@care_provider_admin_required
@audit_log('DEACTIVATE', 'staff_user')
def care_provider_deactivate_staff_user(user_id):
    with ConnectionManager() as conn:
        result = StaffUserService(conn).care_provider_admin_deactivate_staff_user(int(current_user.id), user_id)

    if result == AdminDeactivateStaffUserResult.SUCCESS:
        flash(gettext('Staff user deactivated.'), 'success')
    elif result == AdminDeactivateStaffUserResult.NOT_FOUND:
        flash(gettext('Staff user not found.'), 'danger')
    elif result == AdminDeactivateStaffUserResult.FORBIDDEN:
        flash(gettext('You cannot deactivate this staff user.'), 'danger')
    else:
        flash(gettext('Deactivation failed.'), 'danger')

    return redirect(url_for('care_provider_staff_users'))


@app.route('/admin/<int:care_provider_id>/staff_users/<int:user_id>/reset_password', methods=['POST'])
@login_required
@admin_required
@audit_log('PASSWORD_RESET', 'staff_user')
def admin_reset_staff_user_password(care_provider_id, user_id):
    # SPID/CIE users have no password.
    if AUTH_METHOD != 'local':
        abort(404)

    new_password = request.form.get('new_password') or ''
    confirm = request.form.get('confirm_password') or ''
 
    if new_password != confirm:
        flash(gettext('Passwords do not match.'), 'danger')
        return redirect(url_for('admin_staff_users', care_provider_id=care_provider_id))
    if len(new_password) < 8:
        flash(gettext('The password must be at least 8 characters.'), 'danger')
        return redirect(url_for('admin_staff_users', care_provider_id=care_provider_id))
 
    admin_id = int(current_user.id)
    with ConnectionManager() as conn:
        staff_user_service = StaffUserService(conn)
        result = staff_user_service.admin_reset_staff_user_password(admin_id, user_id, new_password)
 
    if result == AdminResetPasswordResult.SUCCESS:
        flash(gettext('Password updated.'), 'success')
    elif result == AdminResetPasswordResult.NOT_FOUND:
        flash(gettext('User not found.'), 'danger')
    elif result == AdminResetPasswordResult.FORBIDDEN:
        flash(gettext('You cannot change that password.'), 'danger')
    else:
        flash(gettext('Password update failed.'), 'danger')
 
    return redirect(url_for('admin_staff_users', care_provider_id=care_provider_id))
    

@app.route('/admin/<int:care_provider_id>/staff_users/<int:user_id>/deactivate', methods=['POST'])
@login_required
@admin_required
@audit_log('DEACTIVATE', 'staff_user')
def admin_deactivate_staff_user(care_provider_id, user_id):
    admin_id = int(current_user.id)
    with ConnectionManager() as conn:
        staff_user_service = StaffUserService(conn)
        result = staff_user_service.admin_deactivate_staff_user(admin_id, user_id)
 
    if result == AdminDeactivateStaffUserResult.SUCCESS:
        flash(gettext('Staff user deactivated.'), 'success')
    elif result == AdminDeactivateStaffUserResult.NOT_FOUND:
        flash(gettext('Staff user not found.'), 'danger')
    elif result == AdminDeactivateStaffUserResult.FORBIDDEN:
        flash(gettext('You cannot deactivate this staff user.'), 'danger')
    else:
        flash(gettext('Deactivation failed.'), 'danger')
 
    return redirect(url_for('admin_staff_users', care_provider_id=care_provider_id))


# -----------------------------------------------------------------------------
# Participant codes, managed by the system administrator (any care provider) and
# by care provider administrators (their own only). Same page and same actions:
# the two sets of routes differ only in who decides the care provider.
# -----------------------------------------------------------------------------
def _render_participants(care_provider_id, endpoint_prefix, /, **url_args):
    with ConnectionManager() as conn:
        care_provider = CareProviderService(conn).get_care_provider_by_id(care_provider_id)
        if care_provider is None:
            abort(404)
        participants = ParticipantService(conn).get_participants(care_provider_id)

    # Anonymizing and deleting collected data: system administrator only.
    can_remove_used = endpoint_prefix == 'admin'
    actions = ('rename', 'delete') + (('anonymize', 'erase') if can_remove_used else ())
    for row in participants:
        for action in actions:
            row[f'{action}_url'] = url_for(
                f'{endpoint_prefix}_{action}_participant', participant_id=row['id'], **url_args
            )

    return render_template(
        'participants.html',
        participants=participants,
        care_provider_name=care_provider['full_name'],
        add_url=url_for(f'{endpoint_prefix}_add_participants', **url_args),
        can_remove_used=can_remove_used,
    )


def _add_participants_from_form(care_provider_id):
    def shorten(values):
        return ', '.join(str(v) for v in values[:10]) + (', …' if len(values) > 10 else '')

    with ConnectionManager() as conn:
        if CareProviderService(conn).get_care_provider_by_id(care_provider_id) is None:
            abort(404)
        result, report = ParticipantService(conn).add_codes(care_provider_id, request.form.get('codes') or '')

    if result == AddParticipantsResult.SUCCESS:
        if report['added']:
            flash(gettext('Codes added: %(count)s.', count=report['added']), 'success')
        if report['existing']:
            flash(gettext('Codes already present, not added again: %(codes)s',
                          codes=shorten(report['existing'])), 'warning')
    elif result == AddParticipantsResult.NO_CODES:
        flash(gettext('Enter at least one code.'), 'danger')
    elif result == AddParticipantsResult.INVALID_CODES:
        # Line numbers only: an invalid line may contain personal data.
        flash(gettext('No code was added. These lines are not valid codes: %(lines)s',
                      lines=shorten(report['invalid_lines'])), 'danger')
    else:
        flash(gettext('Could not add the codes.'), 'danger')


def _flash_participant_result(result, success_message):
    if result == UpdateParticipantResult.SUCCESS:
        flash(success_message, 'success')
    elif result == UpdateParticipantResult.NOT_FOUND:
        flash(gettext('Code not found.'), 'danger')
    elif result == UpdateParticipantResult.INVALID_CODE:
        flash(gettext('The code is not valid.'), 'danger')
    elif result == UpdateParticipantResult.CODE_EXISTS:
        flash(gettext('This code already exists.'), 'warning')
    elif result == UpdateParticipantResult.CONFIRMATION_MISMATCH:
        flash(gettext('Nothing was changed: the code you typed does not match.'), 'danger')
    else:
        flash(gettext('This code is already in use: it cannot be changed or deleted.'), 'danger')


def _rename_participant_from_form(care_provider_id, participant_id):
    with ConnectionManager() as conn:
        result = ParticipantService(conn).rename_code(
            care_provider_id, participant_id, request.form.get('code') or ''
        )
    _flash_participant_result(result, gettext('Code updated.'))


def _delete_participant(care_provider_id, participant_id):
    with ConnectionManager() as conn:
        result = ParticipantService(conn).delete_code(care_provider_id, participant_id)
    _flash_participant_result(result, gettext('Code deleted.'))


@app.route('/admin/<int:care_provider_id>/participants', methods=['GET'])
@login_required
@admin_required
def admin_participants(care_provider_id):
    return _render_participants(care_provider_id, 'admin', care_provider_id=care_provider_id)


@app.route('/admin/<int:care_provider_id>/participants/add', methods=['POST'])
@login_required
@admin_required
@audit_log('CREATE', 'participant')
def admin_add_participants(care_provider_id):
    _add_participants_from_form(care_provider_id)
    return redirect(url_for('admin_participants', care_provider_id=care_provider_id))


@app.route('/admin/<int:care_provider_id>/participants/<int:participant_id>/rename', methods=['POST'])
@login_required
@admin_required
@audit_log('UPDATE', 'participant')
def admin_rename_participant(care_provider_id, participant_id):
    _rename_participant_from_form(care_provider_id, participant_id)
    return redirect(url_for('admin_participants', care_provider_id=care_provider_id))


@app.route('/admin/<int:care_provider_id>/participants/<int:participant_id>/delete', methods=['POST'])
@login_required
@admin_required
@audit_log('DELETE', 'participant')
def admin_delete_participant(care_provider_id, participant_id):
    _delete_participant(care_provider_id, participant_id)
    return redirect(url_for('admin_participants', care_provider_id=care_provider_id))


@app.route('/admin/<int:care_provider_id>/participants/<int:participant_id>/anonymize', methods=['POST'])
@login_required
@admin_required
@audit_log('ANONYMIZE', 'participant')
def admin_anonymize_participant(care_provider_id, participant_id):
    """Irreversible: drop device, code and care provider, keep the data."""
    with ConnectionManager() as conn:
        result = ParticipantService(conn).anonymize(
            care_provider_id, participant_id, request.form.get('confirm_code') or ''
        )
    _flash_participant_result(result, gettext('Participant anonymized.'))
    return redirect(url_for('admin_participants', care_provider_id=care_provider_id))


@app.route('/admin/<int:care_provider_id>/participants/<int:participant_id>/erase', methods=['POST'])
@login_required
@admin_required
@audit_log('DELETE_WITH_DATA', 'participant')
def admin_erase_participant(care_provider_id, participant_id):
    """Irreversible: delete the participant, the device and all the collected data."""
    with ConnectionManager() as conn:
        result = ParticipantService(conn).delete_with_data(
            care_provider_id, participant_id, request.form.get('confirm_code') or ''
        )
    _flash_participant_result(result, gettext('Participant and all their data deleted.'))
    return redirect(url_for('admin_participants', care_provider_id=care_provider_id))


@app.route('/care_provider/participants', methods=['GET'])
@login_required
@care_provider_admin_required
def care_provider_participants():
    return _render_participants(g.care_provider_admin_scope, 'care_provider')


@app.route('/care_provider/participants/add', methods=['POST'])
@login_required
@care_provider_admin_required
@audit_log('CREATE', 'participant')
def care_provider_add_participants():
    _add_participants_from_form(g.care_provider_admin_scope)
    return redirect(url_for('care_provider_participants'))


@app.route('/care_provider/participants/<int:participant_id>/rename', methods=['POST'])
@login_required
@care_provider_admin_required
@audit_log('UPDATE', 'participant')
def care_provider_rename_participant(participant_id):
    _rename_participant_from_form(g.care_provider_admin_scope, participant_id)
    return redirect(url_for('care_provider_participants'))


@app.route('/care_provider/participants/<int:participant_id>/delete', methods=['POST'])
@login_required
@care_provider_admin_required
@audit_log('DELETE', 'participant')
def care_provider_delete_participant(participant_id):
    _delete_participant(g.care_provider_admin_scope, participant_id)
    return redirect(url_for('care_provider_participants'))


# Template filters
try:
    _DISPLAY_TZ = ZoneInfo(DISPLAY_TIMEZONE)
except (ZoneInfoNotFoundError, ValueError):
    _DISPLAY_TZ = timezone.utc


@app.template_filter('local_datetime')
def local_datetime(value, fmt='%d/%m/%Y %H:%M'):
    """Naive UTC (as stored, e.g. last_login) -> date and time in DISPLAY_TIMEZONE."""
    if not value:
        return '—'
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(_DISPLAY_TZ).strftime(fmt)


@app.template_filter('number')
def format_number(value):
    """Format a number with thousands separator."""
    if value is None:
        return '-'
    try:
        return f"{int(value):,}"
    except (ValueError, TypeError):
        return value


@app.context_processor
def utility_processor():
    """Make static URL function available in templates. Flask-Babel provides _ and gettext automatically."""
    def static_url(filename):
        """Generate full URL for static files."""
        return url_for('static', filename=filename)
    
    return {
        '_': gettext,
        'current_language': get_locale,
        'static_url': static_url
    }

@app.route('/change_language')
def change_language():
    """Change the application language."""
    lang = request.args.get('lang', DEFAULT_LANGUAGE)
    if lang in LANGUAGES:
        session['language'] = lang

    # Get the referrer URL
    referrer = request.referrer
    if not referrer:
        return redirect(url_for('root'))

    # Parse the referrer URL to preserve existing query parameters
    from urllib.parse import urlparse, parse_qs, urlencode
    parsed = urlparse(referrer)
    params = parse_qs(parsed.query)

    # Update the lang parameter
    params['lang'] = [lang]

    # Reconstruct the URL with updated parameters
    new_query = urlencode(params, doseq=True)
    path = parsed.path

    return redirect(f"{path}?{new_query}")

# Run the Flask app
if __name__ == '__main__':
    # This only runs with 'python app.py'
    if DEBUG:
        # Development: Use Flask's server
        app.run(host=HOST, port=PORT, debug=DEBUG)
    else:
        # Production: Warn the user
        print("For production, use: gunicorn -b 0.0.0.0:5000 app:app")
        app.run(host=HOST, port=PORT, debug=DEBUG)
