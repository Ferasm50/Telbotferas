#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import re
import math
import time
import json
import uuid
import logging
import threading
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_DOWN, InvalidOperation
from contextlib import contextmanager
from typing import Optional, Dict, List, Tuple, Any, Union

import telebot
from telebot import types
import mysql.connector
from mysql.connector import pooling, Error as MySQLError
from dotenv import load_dotenv

# ==================== Load environment ====================
load_dotenv()

BOT_TOKEN = os.getenv('BOT_TOKEN')
ADMIN_IDS = [int(x.strip()) for x in os.getenv('ADMIN_IDS', '').split(',') if x.strip()]
DB_CONFIG = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', 3306)),
    'database': os.getenv('DB_NAME', 'telegram_exchange_bot'),
    'user': os.getenv('DB_USER', 'root'),
    'password': os.getenv('DB_PASSWORD', ''),
    'charset': 'utf8mb4',
    'use_unicode': True,
    'autocommit': False,
    'pool_name': 'bot_pool',
    'pool_size': 10,
    'pool_reset_session': True,
    'connection_timeout': 30,
    'buffered': True,
}

# Default settings (from .env, overridden by DB)
COMMISSION_RATE_DEFAULT = Decimal(os.getenv('COMMISSION_RATE', '0.20'))
COMPENSATION_RATE_DEFAULT = Decimal(os.getenv('COMPENSATION_RATE', '0.10'))
PENDING_REWARD_HOURS_DEFAULT = int(os.getenv('PENDING_REWARD_HOURS', '24'))
MIN_WITHDRAWAL_DEFAULT = Decimal(os.getenv('MIN_WITHDRAWAL', '1.00'))
MAX_WITHDRAWAL_DEFAULT = Decimal(os.getenv('MAX_WITHDRAWAL', '1000.00'))
MAX_ACTIVE_TASKS_DEFAULT = int(os.getenv('MAX_ACTIVE_TASKS', '5'))
TASK_TIMEOUT_HOURS_DEFAULT = int(os.getenv('TASK_TIMEOUT_HOURS', '24'))
AUTO_BAN_WARNING_COUNT_DEFAULT = int(os.getenv('AUTO_BAN_WARNING_COUNT', '3'))

# ==================== Logging ====================
LOG_DIR = 'logs'
os.makedirs(LOG_DIR, exist_ok=True)

logger = logging.getLogger('bot')
logger.setLevel(logging.INFO)
formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s')
file_handler = logging.FileHandler(os.path.join(LOG_DIR, 'bot.log'), encoding='utf-8')
file_handler.setFormatter(formatter)
console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)
logger.addHandler(file_handler)
logger.addHandler(console_handler)

financial_logger = logging.getLogger('financial')
financial_logger.setLevel(logging.INFO)
fin_handler = logging.FileHandler(os.path.join(LOG_DIR, 'financial.log'), encoding='utf-8')
fin_handler.setFormatter(formatter)
financial_logger.addHandler(fin_handler)

error_logger = logging.getLogger('error')
error_logger.setLevel(logging.ERROR)
err_handler = logging.FileHandler(os.path.join(LOG_DIR, 'errors.log'), encoding='utf-8')
err_handler.setFormatter(formatter)
error_logger.addHandler(err_handler)

# ==================== Database connection ====================
class Database:
    _pool = None

    @classmethod
    def initialize(cls):
        if cls._pool is None:
            cls._pool = pooling.MySQLConnectionPool(**DB_CONFIG)
            logger.info("Database pool created")

    @classmethod
    def get_connection(cls):
        return cls._pool.get_connection()

    @classmethod
    @contextmanager
    def transaction(cls):
        conn = cls.get_connection()
        conn.start_transaction()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @classmethod
    def execute(cls, query: str, params: tuple = None, conn=None):
        own = False
        if conn is None:
            conn = cls.get_connection()
            own = True
        cursor = conn.cursor()
        try:
            cursor.execute(query, params or ())
            if own:
                conn.commit()
            return cursor.lastrowid
        except MySQLError as e:
            if own:
                conn.rollback()
            raise
        finally:
            cursor.close()
            if own:
                conn.close()

    @classmethod
    def fetch_one(cls, query: str, params: tuple = None, conn=None):
        own = False
        if conn is None:
            conn = cls.get_connection()
            own = True
        cursor = conn.cursor(dictionary=True, buffered=True)
        try:
            cursor.execute(query, params or ())
            return cursor.fetchone()
        finally:
            cursor.close()
            if own:
                conn.close()

    @classmethod
    def fetch_all(cls, query: str, params: tuple = None, conn=None):
        own = False
        if conn is None:
            conn = cls.get_connection()
            own = True
        cursor = conn.cursor(dictionary=True, buffered=True)
        try:
            cursor.execute(query, params or ())
            return cursor.fetchall()
        finally:
            cursor.close()
            if own:
                conn.close()

# Initialize Database
Database.initialize()

# ==================== Context manager for optional transaction ====================
class _nullcontext:
    def __init__(self, enter_result=None):
        self.enter_result = enter_result
    def __enter__(self):
        return self.enter_result
    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

# ==================== Helper functions ====================
def decimal_to_db(value: Decimal) -> str:
    return str(value.quantize(Decimal('0.0001'), rounding=ROUND_DOWN))

def db_to_decimal(value) -> Decimal:
    return Decimal(value or 0).quantize(Decimal('0.0001'), rounding=ROUND_DOWN)

def generate_idempotency_key(prefix: str, user_id: int, related_id: int = None) -> str:
    # For request creation only, we need a unique key. For idempotency of approvals,
    # we rely on database constraints and status checks.
    return f"{prefix}_{user_id}_{related_id or ''}_{uuid.uuid4().hex[:8]}"

# ==================== Settings Service ====================
class SettingsService:
    DEFAULTS = {
        'commission_rate': COMMISSION_RATE_DEFAULT,
        'compensation_rate': COMPENSATION_RATE_DEFAULT,
        'pending_reward_hours': PENDING_REWARD_HOURS_DEFAULT,
        'min_withdrawal': MIN_WITHDRAWAL_DEFAULT,
        'max_withdrawal': MAX_WITHDRAWAL_DEFAULT,
        'max_active_tasks': MAX_ACTIVE_TASKS_DEFAULT,
        'task_timeout_hours': TASK_TIMEOUT_HOURS_DEFAULT,
        'auto_ban_warning_count': AUTO_BAN_WARNING_COUNT_DEFAULT,
    }

    @staticmethod
    def get(key: str):
        row = Database.fetch_one("SELECT setting_value, setting_type FROM settings WHERE setting_key=%s", (key,))
        if row:
            if row['setting_type'] == 'integer':
                return int(row['setting_value'])
            elif row['setting_type'] == 'decimal':
                return Decimal(row['setting_value'])
            elif row['setting_type'] == 'boolean':
                return row['setting_value'].lower() == 'true'
            else:
                return row['setting_value']
        return SettingsService.DEFAULTS.get(key)

    @staticmethod
    def set(key: str, value, conn=None, updated_by=None):
        # Determine type
        if isinstance(value, bool):
            type_str = 'boolean'
            val_str = 'true' if value else 'false'
        elif isinstance(value, int):
            type_str = 'integer'
            val_str = str(value)
        elif isinstance(value, Decimal):
            type_str = 'decimal'
            val_str = str(value)
        else:
            type_str = 'string'
            val_str = str(value)
        # Upsert
        Database.execute(
            """INSERT INTO settings (setting_key, setting_value, setting_type, updated_by)
               VALUES (%s, %s, %s, %s)
               ON DUPLICATE KEY UPDATE setting_value=VALUES(setting_value), setting_type=VALUES(setting_type), updated_by=VALUES(updated_by)""",
            (key, val_str, type_str, updated_by),
            conn=conn
        )

    @staticmethod
    def validate(key: str, value) -> Tuple[bool, str]:
        if key == 'commission_rate' or key == 'compensation_rate':
            try:
                d = Decimal(value)
                if d < 0 or d > 1:
                    return False, "يجب أن تكون القيمة بين 0 و 1"
                return True, ""
            except:
                return False, "قيمة غير صحيحة"
        elif key == 'pending_reward_hours' or key == 'task_timeout_hours' or key == 'max_active_tasks' or key == 'auto_ban_warning_count':
            try:
                i = int(value)
                if i <= 0:
                    return False, "يجب أن تكون أكبر من 0"
                return True, ""
            except:
                return False, "عدد غير صحيح"
        elif key == 'min_withdrawal':
            try:
                d = Decimal(value)
                if d <= 0:
                    return False, "يجب أن تكون أكبر من 0"
                return True, ""
            except:
                return False, "قيمة غير صحيحة"
        elif key == 'max_withdrawal':
            try:
                d = Decimal(value)
                if d <= 0:
                    return False, "يجب أن تكون أكبر من 0"
                return True, ""
            except:
                return False, "قيمة غير صحيحة"
        else:
            return True, ""

# ==================== RBAC Permissions ====================
PERMISSIONS = {
    'super_admin': [
        'admin_panel', 'view_stats', 'manage_admins', 'change_settings',
        'approve_deposit', 'reject_deposit', 'approve_withdrawal', 'reject_withdrawal',
        'review_tasks', 'warn_user', 'ban_user', 'unban_user', 'broadcast',
        'cancel_campaign', 'pause_campaign', 'resume_campaign',
        'add_payment_method', 'edit_payment_method', 'disable_payment_method',
        'view_logs', 'apply_penalty'
    ],
    'admin': [
        'admin_panel', 'view_stats',
        'approve_deposit', 'reject_deposit', 'approve_withdrawal', 'reject_withdrawal',
        'review_tasks', 'warn_user', 'ban_user', 'unban_user', 'broadcast',
        'cancel_campaign', 'pause_campaign', 'resume_campaign',
        'view_logs', 'apply_penalty'
    ],
    'moderator': [
        'admin_panel', 'view_stats',
        'review_tasks', 'warn_user',
        'view_logs'
    ],
    'finance': [
        'admin_panel', 'view_stats',
        'approve_deposit', 'reject_deposit', 'approve_withdrawal', 'reject_withdrawal',
        'view_logs', 'apply_penalty'
    ]
}

class AdminService:
    @staticmethod
    def is_admin(user_id: int) -> bool:
        if user_id in ADMIN_IDS:
            return True
        row = Database.fetch_one("SELECT id FROM admins WHERE user_id=%s AND is_active=1", (user_id,))
        return row is not None

    @staticmethod
    def get_role(user_id: int) -> Optional[str]:
        if user_id in ADMIN_IDS:
            return 'super_admin'
        row = Database.fetch_one("SELECT role FROM admins WHERE user_id=%s AND is_active=1", (user_id,))
        return row['role'] if row else None

    @staticmethod
    def can(user_id: int, permission: str) -> bool:
        role = AdminService.get_role(user_id)
        if not role:
            return False
        return permission in PERMISSIONS.get(role, [])

    @staticmethod
    def log_action(admin_id: int, action: str, target_type: str = None, target_id: int = None,
                   description: str = None, conn=None, metadata: dict = None):
        Database.execute(
            """INSERT INTO admin_logs (admin_id, action_type, target_type, target_id, description, metadata)
               VALUES (%s,%s,%s,%s,%s,%s)""",
            (admin_id, action, target_type, target_id, description,
             json.dumps(metadata, ensure_ascii=False) if metadata else None),
            conn=conn
        )

    @staticmethod
    def ban_user(admin_id: int, target_user_id: int, reason: str, conn=None):
        Database.execute(
            "UPDATE users SET is_banned=1, ban_reason=%s, banned_at=NOW(), banned_by=%s WHERE user_id=%s",
            (reason, admin_id, target_user_id), conn=conn)
        AdminService.log_action(admin_id, 'ban_user', 'user', target_user_id, reason, conn=conn)

    @staticmethod
    def unban_user(admin_id: int, target_user_id: int, conn=None):
        Database.execute(
            "UPDATE users SET is_banned=0, ban_reason=NULL, banned_at=NULL, banned_by=NULL WHERE user_id=%s",
            (target_user_id,), conn=conn)
        AdminService.log_action(admin_id, 'unban_user', 'user', target_user_id, conn=conn)

    @staticmethod
    def warn_user(admin_id: int, target_user_id: int, reason: str, conn=None):
        # Ensure atomic operation
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            Database.execute(
                "INSERT INTO user_warnings (user_id, admin_id, reason) VALUES (%s,%s,%s)",
                (target_user_id, admin_id, reason), conn=conn)
            Database.execute(
                "UPDATE users SET warnings_count = warnings_count + 1 WHERE user_id=%s",
                (target_user_id,), conn=conn)
            user = Database.fetch_one("SELECT warnings_count FROM users WHERE user_id=%s FOR UPDATE", (target_user_id,), conn=conn)
            if user and user['warnings_count'] >= SettingsService.get('auto_ban_warning_count'):
                Database.execute(
                    "UPDATE users SET is_banned=1, ban_reason='Auto ban: too many warnings', banned_at=NOW(), banned_by=%s WHERE user_id=%s",
                    (admin_id, target_user_id), conn=conn)
                AdminService.log_action(admin_id, 'auto_ban', 'user', target_user_id, 'Auto ban', conn=conn)
            AdminService.log_action(admin_id, 'warn_user', 'user', target_user_id, reason, conn=conn)
            if own:
                conn.commit()
        except Exception:
            if own:
                conn.rollback()
            raise
        finally:
            if own:
                conn.close()

# ==================== Wallet Service ====================
class WalletService:
    @staticmethod
    def get_wallet(user_id: int, for_update=False, conn=None) -> Optional[Dict]:
        query = "SELECT * FROM wallets WHERE user_id = %s"
        if for_update:
            query += " FOR UPDATE"
        return Database.fetch_one(query, (user_id,), conn=conn)

    @staticmethod
    def create_wallet(user_id: int, conn=None) -> Dict:
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            wallet = WalletService.get_wallet(user_id, for_update=True, conn=conn)
            if wallet:
                return wallet
            wallet_id = Database.execute(
                """INSERT INTO wallets (user_id, available_balance, pending_balance, locked_balance,
                       total_earned, total_spent, total_deposited, total_withdrawn)
                   VALUES (%s,0,0,0,0,0,0,0)""",
                (user_id,), conn=conn)
            if own:
                conn.commit()
            return Database.fetch_one("SELECT * FROM wallets WHERE id=%s", (wallet_id,), conn=conn)
        except MySQLError as e:
            if own:
                conn.rollback()
            # If duplicate, fetch existing
            if e.errno == 1062:  # Duplicate entry
                return WalletService.get_wallet(user_id, conn=conn)
            raise
        except Exception:
            if own:
                conn.rollback()
            raise
        finally:
            if own:
                conn.close()

    @staticmethod
    def _ledger(conn, wallet_id: int, user_id: int, tx_type: str, amount: Decimal,
                balance_before: Decimal, balance_after: Decimal,
                ref_type: str = None, ref_id: int = None,
                description: str = None, metadata: dict = None):
        Database.execute(
            """INSERT INTO wallet_transactions
               (wallet_id, user_id, transaction_type, amount, balance_before, balance_after,
                reference_type, reference_id, description, metadata)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (wallet_id, user_id, tx_type, amount, balance_before, balance_after,
             ref_type, ref_id, description, json.dumps(metadata, ensure_ascii=False) if metadata else None),
            conn=conn)
        financial_logger.info(f"Ledger: user={user_id} type={tx_type} amount={amount} before={balance_before} after={balance_after}")

    @staticmethod
    def deposit(user_id: int, amount: Decimal, ref_id: int, conn=None, description="إيداع معتمد"):
        amount = db_to_decimal(amount)
        if amount <= 0:
            raise ValueError("Amount must be positive")
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            wallet = WalletService.get_wallet(user_id, for_update=True, conn=conn)
            if not wallet:
                raise ValueError("Wallet not found")
            new_available = wallet['available_balance'] + amount
            new_deposited = wallet['total_deposited'] + amount
            Database.execute(
                "UPDATE wallets SET available_balance=%s, total_deposited=%s WHERE id=%s",
                (new_available, new_deposited, wallet['id']), conn=conn)
            WalletService._ledger(conn, wallet['id'], user_id, 'deposit', amount,
                                  wallet['available_balance'], new_available,
                                  'deposit', ref_id, description)
            if own:
                conn.commit()
            return new_available
        except Exception:
            if own:
                conn.rollback()
            raise
        finally:
            if own:
                conn.close()

    @staticmethod
    def lock_for_withdrawal(user_id: int, amount: Decimal, ref_id: int, conn=None):
        amount = db_to_decimal(amount)
        if amount <= 0:
            raise ValueError("Amount must be positive")
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            wallet = WalletService.get_wallet(user_id, for_update=True, conn=conn)
            if not wallet:
                raise ValueError("Wallet not found")
            if wallet['available_balance'] < amount:
                raise ValueError("Insufficient available balance")
            new_available = wallet['available_balance'] - amount
            new_locked = wallet['locked_balance'] + amount
            Database.execute(
                "UPDATE wallets SET available_balance=%s, locked_balance=%s WHERE id=%s",
                (new_available, new_locked, wallet['id']), conn=conn)
            WalletService._ledger(conn, wallet['id'], user_id, 'withdrawal_lock', -amount,
                                  wallet['available_balance'], new_available,
                                  'withdrawal', ref_id, "حجز مبلغ للسحب")
            if own:
                conn.commit()
            return new_available
        except Exception:
            if own:
                conn.rollback()
            raise
        finally:
            if own:
                conn.close()

    @staticmethod
    def complete_withdrawal(user_id: int, amount: Decimal, ref_id: int, conn=None):
        amount = db_to_decimal(amount)
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            wallet = WalletService.get_wallet(user_id, for_update=True, conn=conn)
            if not wallet:
                raise ValueError("Wallet not found")
            if wallet['locked_balance'] < amount:
                raise ValueError("Insufficient locked balance")
            new_locked = wallet['locked_balance'] - amount
            new_withdrawn = wallet['total_withdrawn'] + amount
            Database.execute(
                "UPDATE wallets SET locked_balance=%s, total_withdrawn=%s WHERE id=%s",
                (new_locked, new_withdrawn, wallet['id']), conn=conn)
            WalletService._ledger(conn, wallet['id'], user_id, 'withdrawal_complete', -amount,
                                  wallet['locked_balance'], new_locked,
                                  'withdrawal', ref_id, "تنفيذ سحب")
            if own:
                conn.commit()
            return new_locked
        except Exception:
            if own:
                conn.rollback()
            raise
        finally:
            if own:
                conn.close()

    @staticmethod
    def refund_withdrawal(user_id: int, amount: Decimal, ref_id: int, conn=None):
        amount = db_to_decimal(amount)
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            wallet = WalletService.get_wallet(user_id, for_update=True, conn=conn)
            if not wallet:
                raise ValueError("Wallet not found")
            if wallet['locked_balance'] < amount:
                raise ValueError("Insufficient locked balance")
            new_locked = wallet['locked_balance'] - amount
            new_available = wallet['available_balance'] + amount
            Database.execute(
                "UPDATE wallets SET locked_balance=%s, available_balance=%s WHERE id=%s",
                (new_locked, new_available, wallet['id']), conn=conn)
            WalletService._ledger(conn, wallet['id'], user_id, 'refund', amount,
                                  wallet['available_balance'], new_available,
                                  'withdrawal_refund', ref_id, "استرداد سحب مرفوض")
            if own:
                conn.commit()
            return new_available
        except Exception:
            if own:
                conn.rollback()
            raise
        finally:
            if own:
                conn.close()

    @staticmethod
    def add_pending_reward(user_id: int, amount: Decimal, task_id: int, conn=None):
        amount = db_to_decimal(amount)
        release_hours = SettingsService.get('pending_reward_hours')
        release_at = datetime.now() + timedelta(hours=release_hours)
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            wallet = WalletService.get_wallet(user_id, for_update=True, conn=conn)
            if not wallet:
                raise ValueError("Wallet not found")
            # Check if pending reward already exists for this task
            existing = Database.fetch_one(
                "SELECT id FROM pending_rewards WHERE task_id=%s", (task_id,), conn=conn)
            if existing:
                # Already exists, do not create again
                return existing['id']
            new_pending = wallet['pending_balance'] + amount
            # لا نزيد total_earned هنا، بل عند الإفراج
            Database.execute(
                "UPDATE wallets SET pending_balance=%s WHERE id=%s",
                (new_pending, wallet['id']), conn=conn)
            idem = generate_idempotency_key('pending', user_id, task_id)
            pending_id = Database.execute(
                """INSERT INTO pending_rewards
                   (user_id, wallet_id, task_id, amount, release_at, idempotency_key)
                   VALUES (%s,%s,%s,%s,%s,%s)""",
                (user_id, wallet['id'], task_id, amount, release_at, idem), conn=conn)
            WalletService._ledger(conn, wallet['id'], user_id, 'pending_reward', amount,
                                  wallet['pending_balance'], new_pending,
                                  'pending_reward', pending_id, "مكافأة معلقة")
            if own:
                conn.commit()
            return pending_id
        except MySQLError as e:
            if own:
                conn.rollback()
            if e.errno == 1062:  # Duplicate
                # Fetch existing
                existing = Database.fetch_one("SELECT id FROM pending_rewards WHERE task_id=%s", (task_id,), conn=conn)
                if existing:
                    return existing['id']
                raise
            raise
        except Exception:
            if own:
                conn.rollback()
            raise
        finally:
            if own:
                conn.close()

    @staticmethod
    def release_pending_reward(pending_id: int, conn=None):
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            pr = Database.fetch_one("SELECT * FROM pending_rewards WHERE id=%s FOR UPDATE", (pending_id,), conn=conn)
            if not pr or pr['status'] != 'pending':
                return False
            wallet = Database.fetch_one("SELECT * FROM wallets WHERE id=%s FOR UPDATE", (pr['wallet_id'],), conn=conn)
            if not wallet:
                return False
            new_pending = wallet['pending_balance'] - pr['amount']
            new_available = wallet['available_balance'] + pr['amount']
            new_earned = wallet['total_earned'] + pr['amount']
            Database.execute(
                "UPDATE wallets SET pending_balance=%s, available_balance=%s, total_earned=%s WHERE id=%s",
                (new_pending, new_available, new_earned, wallet['id']), conn=conn)
            Database.execute(
                "UPDATE pending_rewards SET status='released', released_at=NOW() WHERE id=%s",
                (pending_id,), conn=conn)
            WalletService._ledger(conn, wallet['id'], pr['user_id'], 'pending_release', pr['amount'],
                                  wallet['pending_balance'], new_pending,
                                  'pending_release', pending_id, "تحرير مكافأة معلقة")
            if own:
                conn.commit()
            return True
        except Exception:
            if own:
                conn.rollback()
            raise
        finally:
            if own:
                conn.close()

    @staticmethod
    def cancel_pending_reward(pending_id: int, reason: str, conn=None):
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            pr = Database.fetch_one("SELECT * FROM pending_rewards WHERE id=%s FOR UPDATE", (pending_id,), conn=conn)
            if not pr or pr['status'] != 'pending':
                return False
            wallet = Database.fetch_one("SELECT * FROM wallets WHERE id=%s FOR UPDATE", (pr['wallet_id'],), conn=conn)
            if not wallet:
                return False
            new_pending = wallet['pending_balance'] - pr['amount']
            Database.execute(
                "UPDATE wallets SET pending_balance=%s WHERE id=%s",
                (new_pending, wallet['id']), conn=conn)
            Database.execute(
                "UPDATE pending_rewards SET status='cancelled', released_at=NOW() WHERE id=%s",
                (pending_id,), conn=conn)
            # سجل عقوبة أو حدث احتيال
            WalletService._ledger(conn, wallet['id'], pr['user_id'], 'penalty', -pr['amount'],
                                  wallet['pending_balance'], new_pending,
                                  'pending_cancel', pending_id, reason)
            Database.execute(
                "INSERT INTO fraud_events (user_id, task_id, campaign_id, event_type, severity, description) "
                "SELECT user_id, task_id, NULL, 'membership_removed', 'medium', %s FROM pending_rewards WHERE id=%s",
                (reason, pending_id), conn=conn)
            if own:
                conn.commit()
            return True
        except Exception:
            if own:
                conn.rollback()
            raise
        finally:
            if own:
                conn.close()

    @staticmethod
    def apply_penalty(user_id: int, amount: Decimal, admin_id: int, reason: str, conn=None):
        amount = db_to_decimal(amount)
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            wallet = WalletService.get_wallet(user_id, for_update=True, conn=conn)
            if not wallet:
                raise ValueError("Wallet not found")
            if wallet['available_balance'] < amount:
                amount = wallet['available_balance']  # خصم المتاح فقط
            if amount <= 0:
                return True
            new_available = wallet['available_balance'] - amount
            Database.execute(
                "UPDATE wallets SET available_balance=%s WHERE id=%s",
                (new_available, wallet['id']), conn=conn)
            WalletService._ledger(conn, wallet['id'], user_id, 'penalty', -amount,
                                  wallet['available_balance'], new_available,
                                  'penalty', None, f"عقوبة: {reason}", {'admin_id': admin_id})
            AdminService.log_action(admin_id, 'apply_penalty', 'user', user_id, reason, conn=conn)
            if own:
                conn.commit()
            return True
        except Exception:
            if own:
                conn.rollback()
            raise
        finally:
            if own:
                conn.close()

# ==================== Campaign Budget Reservation ====================
class BudgetReservationService:
    @staticmethod
    def reserve(advertiser_id: int, campaign_id: int, amount: Decimal, conn=None):
        res_id = Database.execute(
            """INSERT INTO campaign_budget_reservations
               (campaign_id, advertiser_id, reserved_amount, spent_amount, remaining_amount, refunded_amount, status)
               VALUES (%s,%s,%s,0,%s,0,'active')""",
            (campaign_id, advertiser_id, amount, amount), conn=conn)
        return res_id

    @staticmethod
    def get(campaign_id: int, conn=None) -> Optional[Dict]:
        return Database.fetch_one("SELECT * FROM campaign_budget_reservations WHERE campaign_id=%s", (campaign_id,), conn=conn)

    @staticmethod
    def spend(campaign_id: int, amount: Decimal, conn=None):
        # Lock reservation and check budget
        res = Database.fetch_one(
            "SELECT * FROM campaign_budget_reservations WHERE campaign_id=%s FOR UPDATE", (campaign_id,), conn=conn)
        if not res or res['status'] != 'active':
            raise ValueError("Reservation not active")
        if res['remaining_amount'] < amount:
            raise ValueError("Insufficient campaign budget")
        new_spent = res['spent_amount'] + amount
        new_remaining = res['remaining_amount'] - amount
        new_status = 'exhausted' if new_remaining == 0 else 'active'
        Database.execute(
            "UPDATE campaign_budget_reservations SET spent_amount=%s, remaining_amount=%s, status=%s WHERE campaign_id=%s",
            (new_spent, new_remaining, new_status, campaign_id), conn=conn)

    @staticmethod
    def refund(campaign_id: int, amount: Decimal, conn=None):
        res = Database.fetch_one(
            "SELECT * FROM campaign_budget_reservations WHERE campaign_id=%s FOR UPDATE", (campaign_id,), conn=conn)
        if not res or res['status'] != 'active':
            return False
        if res['remaining_amount'] < amount:
            amount = res['remaining_amount']
        if amount <= 0:
            return False
        # Update reservation
        new_remaining = res['remaining_amount'] - amount
        new_refunded = res['refunded_amount'] + amount
        new_status = 'refunded' if new_remaining == 0 else 'active'
        Database.execute(
            "UPDATE campaign_budget_reservations SET refunded_amount=%s, remaining_amount=%s, status=%s WHERE campaign_id=%s",
            (new_refunded, new_remaining, new_status, campaign_id), conn=conn)
        # Refund to advertiser wallet: move from locked_balance to available_balance
        advertiser_id = res['advertiser_id']
        wallet = WalletService.get_wallet(advertiser_id, for_update=True, conn=conn)
        if not wallet:
            raise ValueError("Advertiser wallet not found")
        if wallet['locked_balance'] < amount:
            raise ValueError("Insufficient locked balance for refund")
        new_locked = wallet['locked_balance'] - amount
        new_available = wallet['available_balance'] + amount
        Database.execute(
            "UPDATE wallets SET locked_balance=%s, available_balance=%s WHERE id=%s",
            (new_locked, new_available, wallet['id']), conn=conn)
        WalletService._ledger(conn, wallet['id'], advertiser_id, 'campaign_refund', amount,
                              wallet['locked_balance'], new_locked,
                              'campaign', campaign_id, "استرداد حملة",
                              {'available_before': wallet['available_balance'], 'available_after': new_available})
        return True

# ==================== Campaign Service ====================
class CampaignService:
    @staticmethod
    def calculate_costs(required_count: int, reward: Decimal, commission_rate: Decimal, compensation_rate: Decimal) -> Dict:
        base_cost = required_count * reward
        commission = base_cost * commission_rate
        comp_count = math.ceil(required_count * float(compensation_rate))
        comp_budget = comp_count * reward
        total = base_cost + commission + comp_budget
        return {
            'base_cost': base_cost,
            'commission': commission,
            'compensation_count': comp_count,
            'compensation_budget': comp_budget,
            'total_budget': total
        }

    @staticmethod
    def create_campaign(advertiser_id: int, platform: str, task_type: str, url: str,
                        required_count: int, reward: Decimal, description: str = None):
        commission_rate = SettingsService.get('commission_rate')
        compensation_rate = SettingsService.get('compensation_rate')
        costs = CampaignService.calculate_costs(required_count, reward, commission_rate, compensation_rate)
        total_budget = costs['total_budget']
        with Database.transaction() as conn:
            wallet = WalletService.get_wallet(advertiser_id, for_update=True, conn=conn)
            if not wallet:
                return False, "المحفظة غير موجودة"
            if wallet['available_balance'] < total_budget:
                return False, f"رصيد غير كافٍ. المطلوب: {total_budget}، المتاح: {wallet['available_balance']}"
            # Lock budget (move from available to locked)
            new_available = wallet['available_balance'] - total_budget
            new_locked = wallet['locked_balance'] + total_budget
            Database.execute(
                "UPDATE wallets SET available_balance=%s, locked_balance=%s WHERE id=%s",
                (new_available, new_locked, wallet['id']), conn=conn)
            WalletService._ledger(conn, wallet['id'], advertiser_id, 'campaign_reservation', -total_budget,
                                  wallet['available_balance'], new_available,
                                  'campaign', None, "حجز ميزانية حملة", costs)
            # Create campaign
            campaign_id = Database.execute(
                """INSERT INTO campaigns
                   (advertiser_id, platform, task_type, target_url, target_description,
                    required_count, compensation_count, reward_per_task,
                    base_cost, commission_amount, compensation_budget, total_budget,
                    status, starts_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'active',NOW())""",
                (advertiser_id, platform, task_type, url, description,
                 required_count, costs['compensation_count'], reward,
                 costs['base_cost'], costs['commission'], costs['compensation_budget'], total_budget),
                conn=conn)
            # Create budget reservation record
            BudgetReservationService.reserve(advertiser_id, campaign_id, total_budget, conn=conn)
            # Record platform commission income
            Database.execute(
                "INSERT INTO platform_ledger (transaction_type, amount, reference_type, reference_id, description) "
                "VALUES ('commission', %s, 'campaign', %s, 'عمولة حملة')",
                (costs['commission'], campaign_id), conn=conn)
            return True, campaign_id

    @staticmethod
    def get_available_campaigns(user_id: int, conn=None):
        return Database.fetch_all(
            """SELECT c.*, 
                      (c.required_count + c.compensation_count - c.completed_tasks) as remaining_slots
               FROM campaigns c
               WHERE c.status='active'
                 AND c.completed_tasks < (c.required_count + c.compensation_count)
                 AND NOT EXISTS (
                     SELECT 1 FROM tasks t 
                     WHERE t.campaign_id=c.id AND t.executor_id=%s
                 )
               ORDER BY c.created_at DESC""",
            (user_id,), conn=conn)

    @staticmethod
    def assign_task(campaign_id: int, executor_id: int, conn=None):
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            campaign = Database.fetch_one("SELECT * FROM campaigns WHERE id=%s FOR UPDATE", (campaign_id,), conn=conn)
            if not campaign or campaign['status'] != 'active':
                return False, "الحملة غير نشطة"
            # الهدف الكلي
            total_target = campaign['required_count'] + campaign['compensation_count']
            if campaign['completed_tasks'] >= total_target:
                return False, "اكتملت الحملة"
            existing = Database.fetch_one(
                "SELECT id FROM tasks WHERE campaign_id=%s AND executor_id=%s",
                (campaign_id, executor_id), conn=conn)
            if existing:
                return False, "لديك مهمة بالفعل في هذه الحملة"
            active_count = Database.fetch_one(
                "SELECT COUNT(*) as cnt FROM tasks WHERE executor_id=%s AND status IN ('assigned','submitted','under_review')",
                (executor_id,), conn=conn)['cnt']
            if active_count >= SettingsService.get('max_active_tasks'):
                return False, "وصلت للحد الأقصى من المهام النشطة"
            task_id = Database.execute(
                "INSERT INTO tasks (campaign_id, executor_id, status, reward_amount, assigned_at) VALUES (%s,%s,'assigned',%s,NOW())",
                (campaign_id, executor_id, campaign['reward_per_task']), conn=conn)
            if own:
                conn.commit()
            return True, task_id
        except Exception as e:
            if own:
                conn.rollback()
            return False, str(e)
        finally:
            if own:
                conn.close()

    @staticmethod
    def verify_telegram_task(task_id: int, user_id: int, bot) -> Tuple[bool, str]:
        task = Database.fetch_one(
            """SELECT t.*, c.target_url, c.platform
               FROM tasks t JOIN campaigns c ON t.campaign_id=c.id
               WHERE t.id=%s AND t.executor_id=%s""",
            (task_id, user_id))
        if not task:
            return False, "المهمة غير موجودة"
        if task['platform'] != 'telegram':
            return False, "ليست مهمة تيليجرام"
        m = re.search(r't\.me/([a-zA-Z0-9_]+)', task['target_url'])
        if m:
            channel = m.group(1)
        else:
            m = re.search(r'@([a-zA-Z0-9_]+)', task['target_url'])
            if m:
                channel = m.group(1)
            else:
                return False, "رابط غير صالح"
        try:
            member = bot.get_chat_member(f"@{channel}", user_id)
            if member.status in ['creator', 'administrator', 'member']:
                return True, "تم التحقق"
            else:
                return False, "غير مشترك في القناة"
        except telebot.apihelper.ApiException as e:
            logger.error(f"Telegram API error: {e}")
            return False, "تعذر التحقق، تأكد من صلاحيات البوت"

    @staticmethod
    def submit_task(task_id: int, user_id: int, proof_file_id: str = None, caption: str = None, conn=None):
        own = False
        if conn is None:
            conn = Database.get_connection()
            own = True
            conn.start_transaction()
        try:
            task = Database.fetch_one("SELECT * FROM tasks WHERE id=%s AND executor_id=%s FOR UPDATE", (task_id, user_id), conn=conn)
            if not task or task['status'] != 'assigned':
                return False, "لا يمكن إرسال هذه المهمة الآن"
            # إذا كانت هناك إثباتات سابقة معلقة، نمنع إنشاء إثبات جديد
            existing_sub = Database.fetch_one(
                "SELECT id FROM task_submissions WHERE task_id=%s AND status='pending'", (task_id,), conn=conn)
            if existing_sub:
                return False, "لديك إثبات قيد المراجعة بالفعل"
            Database.execute("UPDATE tasks SET status='submitted', submitted_at=NOW() WHERE id=%s", (task_id,), conn=conn)
            if proof_file_id:
                Database.execute(
                    "INSERT INTO task_submissions (task_id, user_id, proof_type, telegram_file_id, status) VALUES (%s,%s,'screenshot',%s,'pending')",
                    (task_id, user_id, proof_file_id), conn=conn)
            if own:
                conn.commit()
            return True, "تم الإرسال"
        except Exception as e:
            if own:
                conn.rollback()
            return False, str(e)
        finally:
            if own:
                conn.close()

    @staticmethod
    def approve_task(task_id: int, admin_id: Optional[int] = None):
        with Database.transaction() as conn:
            task = Database.fetch_one("SELECT * FROM tasks WHERE id=%s FOR UPDATE", (task_id,), conn=conn)
            if not task or task['status'] != 'submitted':
                return False, "حالة المهمة غير صحيحة"
            # منع تكرار الموافقة: التحقق من عدم وجود pending_reward لهذه المهمة
            existing_reward = Database.fetch_one(
                "SELECT id FROM pending_rewards WHERE task_id=%s", (task_id,), conn=conn)
            if existing_reward:
                return False, "تمت معالجة هذه المهمة مسبقاً"
            # Update task
            Database.execute("UPDATE tasks SET status='approved', reviewed_at=NOW(), reviewed_by=%s WHERE id=%s",
                             (admin_id, task_id), conn=conn)
            # Update submission if exists
            Database.execute("UPDATE task_submissions SET status='approved', reviewed_at=NOW(), reviewed_by=%s WHERE task_id=%s AND status='pending'",
                             (admin_id, task_id), conn=conn)
            # Update campaign completed_tasks and approved_tasks
            Database.execute("UPDATE campaigns SET completed_tasks=completed_tasks+1, approved_tasks=approved_tasks+1 WHERE id=%s",
                             (task['campaign_id'],), conn=conn)
            # Spend from campaign budget
            reward = task['reward_amount']
            BudgetReservationService.spend(task['campaign_id'], reward, conn=conn)
            # Add pending reward to worker
            pending_id = WalletService.add_pending_reward(task['executor_id'], reward, task_id, conn=conn)
            # Log action
            if admin_id is not None:
                AdminService.log_action(admin_id, 'approve_task', 'task', task_id, f"Approve task {task_id}", conn=conn)
            else:
                # system approval
                Database.execute(
                    "INSERT INTO admin_logs (admin_id, action_type, target_type, target_id, description) VALUES (NULL,'system_approve_task','task',%s,'System approval')",
                    (task_id,), conn=conn)
            # Check campaign completion
            campaign = Database.fetch_one("SELECT * FROM campaigns WHERE id=%s FOR UPDATE", (task['campaign_id'],), conn=conn)
            total_target = campaign['required_count'] + campaign['compensation_count']
            if campaign['completed_tasks'] >= total_target:
                # Mark completed
                Database.execute("UPDATE campaigns SET status='completed', ends_at=NOW() WHERE id=%s", (campaign['id'],), conn=conn)
                # Refund remaining budget
                reservation = BudgetReservationService.get(campaign['id'], conn=conn)
                if reservation and reservation['remaining_amount'] > 0:
                    BudgetReservationService.refund(campaign['id'], reservation['remaining_amount'], conn=conn)
                    AdminService.log_action(admin_id if admin_id else 0, 'campaign_refund', 'campaign', campaign['id'], 
                                            f"Refund {reservation['remaining_amount']}", conn=conn)
            return True, "تمت الموافقة"

    @staticmethod
    def reject_task(task_id: int, admin_id: int, reason: str):
        with Database.transaction() as conn:
            task = Database.fetch_one("SELECT * FROM tasks WHERE id=%s FOR UPDATE", (task_id,), conn=conn)
            if not task or task['status'] != 'submitted':
                return False, "حالة المهمة غير صحيحة"
            Database.execute("UPDATE tasks SET status='rejected', reviewed_at=NOW(), reviewed_by=%s, rejection_reason=%s WHERE id=%s",
                             (admin_id, reason, task_id), conn=conn)
            Database.execute("UPDATE task_submissions SET status='rejected', reviewed_at=NOW(), reviewed_by=%s, rejection_reason=%s WHERE task_id=%s AND status='pending'",
                             (admin_id, reason, task_id), conn=conn)
            Database.execute("UPDATE campaigns SET rejected_tasks=rejected_tasks+1 WHERE id=%s", (task['campaign_id'],), conn=conn)
            if reason in ['fake_proof', 'suspicious', 'fake']:
                Database.execute(
                    "INSERT INTO fraud_events (user_id, task_id, campaign_id, event_type, severity, description) VALUES (%s,%s,%s,'fake_proof','medium',%s)",
                    (task['executor_id'], task_id, task['campaign_id'], reason), conn=conn)
            AdminService.log_action(admin_id, 'reject_task', 'task', task_id, f"Reject task: {reason}", conn=conn)
            return True, "تم الرفض"

    @staticmethod
    def cancel_campaign(campaign_id: int, admin_id: int, reason: str):
        with Database.transaction() as conn:
            campaign = Database.fetch_one("SELECT * FROM campaigns WHERE id=%s FOR UPDATE", (campaign_id,), conn=conn)
            if not campaign or campaign['status'] not in ('active', 'paused'):
                return False, "حالة الحملة لا تسمح بالإلغاء"
            Database.execute("UPDATE campaigns SET status='cancelled', ends_at=NOW() WHERE id=%s", (campaign_id,), conn=conn)
            # Expire all pending tasks
            Database.execute("UPDATE tasks SET status='expired' WHERE campaign_id=%s AND status IN ('assigned','submitted')", (campaign_id,), conn=conn)
            # Refund remaining budget
            reservation = BudgetReservationService.get(campaign_id, conn=conn)
            if reservation and reservation['remaining_amount'] > 0:
                BudgetReservationService.refund(campaign_id, reservation['remaining_amount'], conn=conn)
            AdminService.log_action(admin_id, 'cancel_campaign', 'campaign', campaign_id, f"Cancel: {reason}", conn=conn)
            return True, "تم إلغاء الحملة"

# ==================== Payment Service ====================
class PaymentService:
    @staticmethod
    def get_payment_methods():
        return Database.fetch_all("SELECT * FROM payment_methods WHERE is_active=1")

    @staticmethod
    def create_deposit_request(user_id: int, method_id: int, amount: Decimal, proof_file_id: str = None):
        amount = db_to_decimal(amount)
        idem = generate_idempotency_key('dep', user_id)
        with Database.transaction() as conn:
            # Check if method exists and active
            method = Database.fetch_one("SELECT * FROM payment_methods WHERE id=%s AND is_active=1", (method_id,), conn=conn)
            if not method:
                return False, "طريقة الدفع غير متاحة"
            req_id = Database.execute(
                """INSERT INTO deposit_requests (user_id, payment_method_id, amount, status, proof_file_id, idempotency_key)
                   VALUES (%s,%s,%s,'pending',%s,%s)""",
                (user_id, method_id, amount, proof_file_id, idem), conn=conn)
            return True, req_id

    @staticmethod
    def approve_deposit(deposit_id: int, admin_id: int):
        with Database.transaction() as conn:
            dep = Database.fetch_one("SELECT * FROM deposit_requests WHERE id=%s FOR UPDATE", (deposit_id,), conn=conn)
            if not dep or dep['status'] != 'pending':
                return False, "طلب غير موجود أو معالج مسبقًا"
            # منع تكرار الإضافة: التحقق من عدم وجود معاملة إيداع لنفس الطلب
            existing_tx = Database.fetch_one(
                "SELECT id FROM wallet_transactions WHERE reference_type='deposit' AND reference_id=%s",
                (deposit_id,), conn=conn)
            if existing_tx:
                return False, "تمت معالجة هذا الإيداع مسبقاً"
            Database.execute("UPDATE deposit_requests SET status='approved', processed_by=%s, processed_at=NOW() WHERE id=%s",
                             (admin_id, deposit_id), conn=conn)
            WalletService.deposit(dep['user_id'], dep['amount'], deposit_id, conn=conn, description="إيداع معتمد")
            AdminService.log_action(admin_id, 'approve_deposit', 'deposit', deposit_id, f"Approve deposit {deposit_id}", conn=conn)
            # إشعار المستخدم
            try:
                bot.send_message(dep['user_id'], f"✅ تمت إضافة {dep['amount']} إلى رصيدك.")
            except:
                pass
            return True, "تمت الموافقة على الإيداع"

    @staticmethod
    def reject_deposit(deposit_id: int, admin_id: int, reason: str):
        with Database.transaction() as conn:
            dep = Database.fetch_one("SELECT * FROM deposit_requests WHERE id=%s FOR UPDATE", (deposit_id,), conn=conn)
            if not dep or dep['status'] != 'pending':
                return False, "طلب غير موجود أو معالج مسبقًا"
            Database.execute("UPDATE deposit_requests SET status='rejected', processed_by=%s, processed_at=NOW(), rejection_reason=%s WHERE id=%s",
                             (admin_id, reason, deposit_id), conn=conn)
            AdminService.log_action(admin_id, 'reject_deposit', 'deposit', deposit_id, f"Reject deposit: {reason}", conn=conn)
            # إشعار المستخدم
            try:
                bot.send_message(dep['user_id'], f"❌ تم رفض طلب الإيداع بسبب: {reason}")
            except:
                pass
            return True, "تم رفض الإيداع"

    @staticmethod
    def create_withdrawal_request(user_id: int, method_id: int, amount: Decimal, account_number: str, account_holder: str = None):
        amount = db_to_decimal(amount)
        if amount < SettingsService.get('min_withdrawal'):
            return False, f"الحد الأدنى للسحب {SettingsService.get('min_withdrawal')}"
        if amount > SettingsService.get('max_withdrawal'):
            return False, f"الحد الأقصى للسحب {SettingsService.get('max_withdrawal')}"
        idem = generate_idempotency_key('wd', user_id)
        with Database.transaction() as conn:
            method = Database.fetch_one("SELECT * FROM payment_methods WHERE id=%s AND is_active=1", (method_id,), conn=conn)
            if not method:
                return False, "طريقة السحب غير متاحة"
            # Lock wallet and deduct available balance
            wallet = WalletService.get_wallet(user_id, for_update=True, conn=conn)
            if not wallet or wallet['available_balance'] < amount:
                return False, "رصيد غير كافٍ"
            new_available = wallet['available_balance'] - amount
            new_locked = wallet['locked_balance'] + amount
            Database.execute(
                "UPDATE wallets SET available_balance=%s, locked_balance=%s WHERE id=%s",
                (new_available, new_locked, wallet['id']), conn=conn)
            # Create request
            req_id = Database.execute(
                """INSERT INTO withdrawal_requests (user_id, payment_method_id, amount, account_number, account_holder_name, status, idempotency_key)
                   VALUES (%s,%s,%s,%s,%s,'pending',%s)""",
                (user_id, method_id, amount, account_number, account_holder, idem), conn=conn)
            # Ledger with correct reference
            WalletService._ledger(conn, wallet['id'], user_id, 'withdrawal_lock', -amount,
                                  wallet['available_balance'], new_available,
                                  'withdrawal', req_id, "حجز سحب")
            return True, req_id

    @staticmethod
    def approve_withdrawal(withdrawal_id: int, admin_id: int):
        with Database.transaction() as conn:
            wd = Database.fetch_one("SELECT * FROM withdrawal_requests WHERE id=%s FOR UPDATE", (withdrawal_id,), conn=conn)
            if not wd or wd['status'] != 'pending':
                return False, "طلب غير موجود أو معالج مسبقًا"
            # منع تكرار السحب
            existing_tx = Database.fetch_one(
                "SELECT id FROM wallet_transactions WHERE reference_type='withdrawal' AND reference_id=%s AND transaction_type='withdrawal_complete'",
                (withdrawal_id,), conn=conn)
            if existing_tx:
                return False, "تمت معالجة هذا السحب مسبقاً"
            WalletService.complete_withdrawal(wd['user_id'], wd['amount'], withdrawal_id, conn=conn)
            Database.execute("UPDATE withdrawal_requests SET status='approved', processed_by=%s, processed_at=NOW() WHERE id=%s",
                             (admin_id, withdrawal_id), conn=conn)
            AdminService.log_action(admin_id, 'approve_withdrawal', 'withdrawal', withdrawal_id, f"Approve withdrawal", conn=conn)
            # إشعار المستخدم
            try:
                bot.send_message(wd['user_id'], f"✅ تم تنفيذ طلب السحب بنجاح.")
            except:
                pass
            return True, "تم تنفيذ السحب"

    @staticmethod
    def reject_withdrawal(withdrawal_id: int, admin_id: int, reason: str):
        with Database.transaction() as conn:
            wd = Database.fetch_one("SELECT * FROM withdrawal_requests WHERE id=%s FOR UPDATE", (withdrawal_id,), conn=conn)
            if not wd or wd['status'] != 'pending':
                return False, "طلب غير موجود أو معالج مسبقًا"
            WalletService.refund_withdrawal(wd['user_id'], wd['amount'], withdrawal_id, conn=conn)
            Database.execute("UPDATE withdrawal_requests SET status='rejected', processed_by=%s, processed_at=NOW(), rejection_reason=%s WHERE id=%s",
                             (admin_id, reason, withdrawal_id), conn=conn)
            AdminService.log_action(admin_id, 'reject_withdrawal', 'withdrawal', withdrawal_id, f"Reject withdrawal: {reason}", conn=conn)
            # إشعار المستخدم
            try:
                bot.send_message(wd['user_id'], f"❌ تم رفض طلب السحب وإعادة المبلغ إلى رصيدك. السبب: {reason}")
            except:
                pass
            return True, "تم رفض السحب"

# ==================== Fraud Service ====================
class FraudService:
    @staticmethod
    def record_event(user_id: int, event_type: str, severity: str, description: str, task_id=None, campaign_id=None, score: int = 0):
        Database.execute(
            "INSERT INTO fraud_events (user_id, task_id, campaign_id, event_type, severity, description, metadata) VALUES (%s,%s,%s,%s,%s,%s,%s)",
            (user_id, task_id, campaign_id, event_type, severity, description, json.dumps({'score': score})))
        Database.execute("UPDATE users SET fraud_score = fraud_score + %s WHERE user_id=%s", (score, user_id))

    @staticmethod
    def check_user_fraud(user_id: int) -> Optional[Dict]:
        return Database.fetch_one("SELECT fraud_score, warnings_count FROM users WHERE user_id=%s", (user_id,))

# ==================== Bot initialization ====================
bot = telebot.TeleBot(BOT_TOKEN, parse_mode='HTML')

# ==================== User state management ====================
user_states = {}
state_lock = threading.Lock()

def set_user_state(user_id, action, data=None):
    with state_lock:
        user_states[user_id] = {'action': action, 'data': data or {}}

def get_user_state(user_id):
    with state_lock:
        return user_states.get(user_id)

def clear_user_state(user_id):
    with state_lock:
        user_states.pop(user_id, None)

# ==================== Keyboards ====================
def main_menu_keyboard(user_id=None):
    kb = types.ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    kb.add(
        types.KeyboardButton("💰 رصيدي"),
        types.KeyboardButton("📋 المهام"),
        types.KeyboardButton("💳 شحن رصيد"),
        types.KeyboardButton("💸 سحب"),
        types.KeyboardButton("📈 إنشاء حملة"),
        types.KeyboardButton("📤 إرسال إثبات مهمة"),
        types.KeyboardButton("❓ مساعدة")
    )
    if user_id and AdminService.is_admin(user_id):
        kb.add(types.KeyboardButton("🔐 لوحة الإدارة"))
    return kb

def admin_panel_keyboard():
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("📊 إحصائيات", callback_data="adm_stats"),
        types.InlineKeyboardButton("📋 مهام للمراجعة", callback_data="adm_tasks"),
        types.InlineKeyboardButton("💳 طلبات إيداع", callback_data="adm_deposits"),
        types.InlineKeyboardButton("💸 طلبات سحب", callback_data="adm_withdrawals"),
        types.InlineKeyboardButton("📢 إذاعة", callback_data="adm_broadcast"),
        types.InlineKeyboardButton("👥 المستخدمون", callback_data="adm_users"),
        types.InlineKeyboardButton("⚙️ إعدادات", callback_data="adm_settings"),
        types.InlineKeyboardButton("📜 سجل الإدارة", callback_data="adm_logs"),
        types.InlineKeyboardButton("🚫 المحظورون", callback_data="adm_bans"),
        types.InlineKeyboardButton("💳 طرق الدفع", callback_data="adm_payment_methods"),
    )
    return kb

def payment_methods_keyboard(callback_prefix="paymethod_"):
    methods = PaymentService.get_payment_methods()
    kb = types.InlineKeyboardMarkup(row_width=1)
    for m in methods:
        kb.add(types.InlineKeyboardButton(m['method_name'], callback_data=f"{callback_prefix}{m['id']}"))
    return kb

# ==================== Handlers ====================
@bot.message_handler(commands=['start'])
def cmd_start(message):
    user = message.from_user
    try:
        Database.execute(
            "INSERT IGNORE INTO users (user_id, username, first_name, last_name) VALUES (%s,%s,%s,%s)",
            (user.id, user.username, user.first_name, user.last_name))
        WalletService.create_wallet(user.id)
    except Exception as e:
        logger.exception("Error registering user")
        bot.send_message(message.chat.id, "حدث خطأ أثناء التسجيل، حاول لاحقًا.")
        return
    kb = main_menu_keyboard(user.id)
    bot.send_message(message.chat.id, 
        f"👋 مرحباً {user.first_name}!\n"
        "🤖 أنا بوت تبادل المتابعين والمهام المصغرة\n"
        "استخدم الأزرار للتنقل.",
        reply_markup=kb)

@bot.message_handler(func=lambda m: m.text == "🔐 لوحة الإدارة")
def admin_panel(message):
    if not AdminService.is_admin(message.from_user.id):
        bot.send_message(message.chat.id, "⛔ غير مصرح")
        return
    bot.send_message(message.chat.id, "🔐 لوحة الإدارة", reply_markup=admin_panel_keyboard())

@bot.message_handler(func=lambda m: m.text == "💰 رصيدي")
def show_balance(message):
    wallet = WalletService.get_wallet(message.from_user.id)
    if wallet:
        txt = (f"💰 <b>محفظتك</b>\n\n"
               f"💵 المتاح: {wallet['available_balance']}\n"
               f"⏳ المعلق: {wallet['pending_balance']}\n"
               f"🔒 المحجوز: {wallet['locked_balance']}\n"
               f"📈 إجمالي الأرباح: {wallet['total_earned']}")
    else:
        txt = "❌ لا توجد محفظة"
    bot.send_message(message.chat.id, txt)

@bot.message_handler(func=lambda m: m.text == "📋 المهام")
def list_tasks(message):
    tasks = CampaignService.get_available_campaigns(message.from_user.id)
    if not tasks:
        bot.send_message(message.chat.id, "لا توجد مهام متاحة حالياً.")
        return
    kb = types.InlineKeyboardMarkup(row_width=1)
    for t in tasks:
        btn_text = f"{t['platform']} - {t['reward_per_task']} $ (المتبقي: {t['remaining_slots']})"
        kb.add(types.InlineKeyboardButton(btn_text, callback_data=f"task_{t['id']}"))
    bot.send_message(message.chat.id, "📋 <b>المهام المتاحة:</b>", reply_markup=kb)

@bot.message_handler(func=lambda m: m.text == "💳 شحن رصيد")
def deposit_start(message):
    set_user_state(message.from_user.id, 'awaiting_deposit_method')
    bot.send_message(message.chat.id, "💳 اختر طريقة الدفع:", reply_markup=payment_methods_keyboard())

@bot.callback_query_handler(func=lambda call: call.data.startswith('paymethod_'))
def deposit_method_selected(call):
    user_id = call.from_user.id
    state = get_user_state(user_id)
    if not state or state['action'] != 'awaiting_deposit_method':
        bot.answer_callback_query(call.id, "أنت لست في عملية إيداع")
        return
    method_id = int(call.data.split('_')[1])
    method = Database.fetch_one("SELECT * FROM payment_methods WHERE id=%s AND is_active=1", (method_id,))
    if not method:
        bot.answer_callback_query(call.id, "طريقة غير موجودة")
        return
    set_user_state(user_id, 'awaiting_deposit_amount', {'method_id': method_id})
    bot.edit_message_text(
        f"💳 <b>{method['method_name']}</b>\n"
        f"الحساب: {method['account_details']}\n"
        f"التعليمات: {method['instructions']}\n\n"
        "📤 أرسل المبلغ الذي قمت بتحويله:",
        call.message.chat.id, call.message.message_id)
    bot.answer_callback_query(call.id)

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_deposit_amount')
def deposit_amount_received(message):
    user_id = message.from_user.id
    state = get_user_state(user_id)
    if not state:
        return
    try:
        amount = Decimal(message.text)
        if amount <= 0:
            raise ValueError
    except:
        bot.send_message(message.chat.id, "❌ يرجى إرسال مبلغ صحيح.")
        return
    state['data']['amount'] = amount
    set_user_state(user_id, 'awaiting_deposit_proof', state['data'])
    bot.send_message(message.chat.id, "📎 الآن أرسل صورة الإيصال (سكرين شوت).")

@bot.message_handler(content_types=['photo'], func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_deposit_proof')
def deposit_proof_received(message):
    user_id = message.from_user.id
    state = get_user_state(user_id)
    if not state:
        return
    file_id = message.photo[-1].file_id
    amount = state['data']['amount']
    method_id = state['data']['method_id']
    ok, dep_id = PaymentService.create_deposit_request(user_id, method_id, amount, file_id)
    if ok:
        clear_user_state(user_id)
        bot.send_message(message.chat.id, "✅ تم استلام طلب الشحن وسيتم مراجعته.")
        for aid in ADMIN_IDS:
            try:
                bot.send_photo(aid, file_id, caption=f"طلب إيداع #{dep_id}\nالمستخدم: {user_id}\nالمبلغ: {amount}")
            except Exception as e:
                logger.error(f"Failed to notify admin {aid}: {e}")
    else:
        bot.send_message(message.chat.id, f"❌ فشل إنشاء الطلب: {dep_id}")

@bot.message_handler(func=lambda m: m.text == "💸 سحب")
def withdraw_start(message):
    set_user_state(message.from_user.id, 'awaiting_withdraw_amount')
    bot.send_message(message.chat.id, "💸 أدخل المبلغ الذي تريد سحبه:")

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_withdraw_amount')
def withdraw_amount_received(message):
    user_id = message.from_user.id
    state = get_user_state(user_id)
    try:
        amount = Decimal(message.text)
        if amount < SettingsService.get('min_withdrawal'):
            bot.send_message(message.chat.id, f"الحد الأدنى {SettingsService.get('min_withdrawal')}")
            return
        if amount > SettingsService.get('max_withdrawal'):
            bot.send_message(message.chat.id, f"الحد الأقصى {SettingsService.get('max_withdrawal')}")
            return
    except:
        bot.send_message(message.chat.id, "❌ مبلغ غير صحيح")
        return
    state['data']['amount'] = amount
    set_user_state(user_id, 'awaiting_withdraw_method', state['data'])
    bot.send_message(message.chat.id, "اختر طريقة السحب:", reply_markup=payment_methods_keyboard("wdmethod_"))

@bot.callback_query_handler(func=lambda call: call.data.startswith('wdmethod_'))
def withdraw_method_selected(call):
    user_id = call.from_user.id
    state = get_user_state(user_id)
    if not state or state['action'] != 'awaiting_withdraw_method':
        bot.answer_callback_query(call.id, "أنت لست في عملية سحب")
        return
    method_id = int(call.data.split('_')[1])
    state['data']['method_id'] = method_id
    set_user_state(user_id, 'awaiting_withdraw_account', state['data'])
    bot.edit_message_text("أدخل رقم الحساب/المحفظة:", call.message.chat.id, call.message.message_id)
    bot.answer_callback_query(call.id)

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_withdraw_account')
def withdraw_account_received(message):
    user_id = message.from_user.id
    state = get_user_state(user_id)
    account = message.text.strip()
    if not account:
        bot.send_message(message.chat.id, "❌ رقم الحساب لا يمكن أن يكون فارغاً")
        return
    ok, wd_id = PaymentService.create_withdrawal_request(
        user_id, state['data']['method_id'], state['data']['amount'], account)
    if ok:
        clear_user_state(user_id)
        bot.send_message(message.chat.id, f"✅ تم إنشاء طلب السحب #{wd_id} وسيتم مراجعته.")
        for aid in ADMIN_IDS:
            try:
                bot.send_message(aid, f"طلب سحب #{wd_id}\nالمستخدم: {user_id}\nالمبلغ: {state['data']['amount']}\nالحساب: {account}")
            except Exception as e:
                logger.error(f"Failed to notify admin {aid}: {e}")
    else:
        bot.send_message(message.chat.id, f"❌ {wd_id}")

@bot.message_handler(func=lambda m: m.text == "📈 إنشاء حملة")
def campaign_start(message):
    set_user_state(message.from_user.id, 'awaiting_campaign_platform')
    kb = types.InlineKeyboardMarkup(row_width=2)
    for p in ['telegram', 'instagram', 'tiktok', 'facebook', 'youtube', 'twitter']:
        kb.add(types.InlineKeyboardButton(p, callback_data=f"camp_platform_{p}"))
    bot.send_message(message.chat.id, "اختر المنصة:", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith('camp_platform_'))
def campaign_platform_selected(call):
    user_id = call.from_user.id
    state = get_user_state(user_id)
    if not state or state['action'] != 'awaiting_campaign_platform':
        bot.answer_callback_query(call.id, "أنت لست في عملية إنشاء حملة")
        return
    platform = call.data.split('_')[2]
    state['data']['platform'] = platform
    set_user_state(user_id, 'awaiting_campaign_url', state['data'])
    bot.edit_message_text("أرسل رابط الحساب/القناة:", call.message.chat.id, call.message.message_id)
    bot.answer_callback_query(call.id)

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_campaign_url')
def campaign_url_received(message):
    user_id = message.from_user.id
    state = get_user_state(user_id)
    url = message.text.strip()
    if not url:
        bot.send_message(message.chat.id, "الرابط مطلوب")
        return
    state['data']['url'] = url
    set_user_state(user_id, 'awaiting_campaign_count', state['data'])
    bot.send_message(message.chat.id, "أرسل عدد المتابعين المطلوب:")

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_campaign_count')
def campaign_count_received(message):
    user_id = message.from_user.id
    state = get_user_state(user_id)
    try:
        count = int(message.text)
        if count <= 0:
            raise ValueError
        if count > 100000:  # حد أقصى معقول
            bot.send_message(message.chat.id, "العدد كبير جداً")
            return
    except:
        bot.send_message(message.chat.id, "❌ عدد غير صحيح")
        return
    state['data']['count'] = count
    set_user_state(user_id, 'awaiting_campaign_reward', state['data'])
    bot.send_message(message.chat.id, "أرسل مكافأة كل مهمة (بالدولار):")

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_campaign_reward')
def campaign_reward_received(message):
    user_id = message.from_user.id
    state = get_user_state(user_id)
    try:
        reward = Decimal(message.text)
        if reward <= 0:
            raise ValueError
        if reward > 100:  # حد أقصى معقول
            bot.send_message(message.chat.id, "المكافأة كبيرة جداً")
            return
    except:
        bot.send_message(message.chat.id, "❌ مكافأة غير صحيحة")
        return
    state['data']['reward'] = reward
    costs = CampaignService.calculate_costs(
        state['data']['count'], reward,
        SettingsService.get('commission_rate'),
        SettingsService.get('compensation_rate'))
    summary = (f"📋 <b>ملخص الحملة</b>\n"
               f"المنصة: {state['data']['platform']}\n"
               f"الرابط: {state['data']['url']}\n"
               f"العدد المطلوب: {state['data']['count']}\n"
               f"مكافأة المهمة: {reward}\n\n"
               f"التكلفة الأساسية: {costs['base_cost']}\n"
               f"العمولة: {costs['commission']}\n"
               f"التعويض: {costs['compensation_budget']}\n"
               f"الإجمالي: {costs['total_budget']}\n\n"
               "هل تريد المتابعة؟")
    kb = types.InlineKeyboardMarkup()
    kb.add(types.InlineKeyboardButton("✅ تأكيد", callback_data="camp_confirm"),
           types.InlineKeyboardButton("❌ إلغاء", callback_data="camp_cancel"))
    state['data']['costs'] = {k: str(v) for k, v in costs.items()}
    set_user_state(user_id, 'awaiting_campaign_confirm', state['data'])
    bot.send_message(message.chat.id, summary, reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data == 'camp_confirm')
def campaign_confirm(call):
    user_id = call.from_user.id
    state = get_user_state(user_id)
    if not state or state['action'] != 'awaiting_campaign_confirm':
        bot.answer_callback_query(call.id, "لا توجد عملية تأكيد")
        return
    data = state['data']
    ok, camp_id = CampaignService.create_campaign(
        user_id, data['platform'], 'follow', data['url'],
        data['count'], Decimal(data['reward']))
    if ok:
        clear_user_state(user_id)
        bot.edit_message_text(f"✅ تم إنشاء الحملة #{camp_id} بنجاح!", call.message.chat.id, call.message.message_id)
    else:
        bot.edit_message_text(f"❌ فشل الإنشاء: {camp_id}", call.message.chat.id, call.message.message_id)
    bot.answer_callback_query(call.id)

@bot.callback_query_handler(func=lambda call: call.data == 'camp_cancel')
def campaign_cancel(call):
    user_id = call.from_user.id
    clear_user_state(user_id)
    bot.edit_message_text("تم الإلغاء.", call.message.chat.id, call.message.message_id)
    bot.answer_callback_query(call.id)

# ==================== Task Handlers ====================
@bot.callback_query_handler(func=lambda call: call.data.startswith('task_'))
def task_details(call):
    campaign_id = int(call.data.split('_')[1])
    user_id = call.from_user.id
    ok, task_id = CampaignService.assign_task(campaign_id, user_id)
    if not ok:
        bot.answer_callback_query(call.id, task_id)
        return
    campaign = Database.fetch_one("SELECT * FROM campaigns WHERE id=%s", (campaign_id,))
    txt = (f"📋 <b>مهمة جديدة</b>\n"
           f"المنصة: {campaign['platform']}\n"
           f"الرابط: {campaign['target_url']}\n"
           f"المكافأة: {campaign['reward_per_task']}$\n\n")
    kb = types.InlineKeyboardMarkup()
    if campaign['platform'] == 'telegram':
        kb.add(types.InlineKeyboardButton("✅ تحقق من الاشتراك", callback_data=f"verifytg_{task_id}"))
    else:
        kb.add(types.InlineKeyboardButton("📤 إرسال إثبات", callback_data=f"submitproof_{task_id}"))
    bot.send_message(call.message.chat.id, txt, reply_markup=kb)
    bot.answer_callback_query(call.id)

@bot.callback_query_handler(func=lambda call: call.data.startswith('verifytg_'))
def verify_telegram(call):
    task_id = int(call.data.split('_')[1])
    user_id = call.from_user.id
    ok, msg = CampaignService.verify_telegram_task(task_id, user_id, bot)
    if ok:
        # Submit and approve in one transaction
        submit_ok, _ = CampaignService.submit_task(task_id, user_id)
        if submit_ok:
            approve_ok, _ = CampaignService.approve_task(task_id, admin_id=None)  # system approval
            if approve_ok:
                bot.send_message(call.message.chat.id, "✅ تم التحقق من اشتراكك وإضافة المكافأة المعلقة!")
            else:
                bot.send_message(call.message.chat.id, "حدث خطأ أثناء المعالجة.")
        else:
            bot.send_message(call.message.chat.id, "تعذر إرسال المهمة.")
    else:
        bot.send_message(call.message.chat.id, f"❌ {msg}")
    bot.answer_callback_query(call.id)

@bot.callback_query_handler(func=lambda call: call.data.startswith('submitproof_'))
def submit_proof_start(call):
    task_id = int(call.data.split('_')[1])
    user_id = call.from_user.id
    set_user_state(user_id, 'awaiting_proof_screenshot', {'task_id': task_id})
    bot.send_message(call.message.chat.id, "📎 أرسل صورة الإثبات (سكرين شوت).")
    bot.answer_callback_query(call.id)

@bot.message_handler(content_types=['photo'], func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_proof_screenshot')
def proof_screenshot_received(message):
    user_id = message.from_user.id
    state = get_user_state(user_id)
    task_id = state['data']['task_id']
    file_id = message.photo[-1].file_id
    ok, msg = CampaignService.submit_task(task_id, user_id, file_id)
    if ok:
        clear_user_state(user_id)
        bot.send_message(message.chat.id, "✅ تم إرسال إثباتك وسيتم مراجعته.")
    else:
        bot.send_message(message.chat.id, f"❌ {msg}")

# ==================== Admin Handlers ====================
@bot.callback_query_handler(func=lambda call: call.data.startswith('adm_'))
def admin_callback(call):
    admin_id = call.from_user.id
    if not AdminService.is_admin(admin_id):
        bot.answer_callback_query(call.id, "غير مصرح")
        return
    action = call.data.split('_')[1]
    
    if action == 'stats':
        if not AdminService.can(admin_id, 'view_stats'):
            bot.answer_callback_query(call.id, "لا تملك صلاحية")
            return
        stats = get_statistics()
        txt = (f"📊 <b>إحصائيات</b>\n"
               f"👥 المستخدمون: {stats['total_users']} (محظور: {stats['banned_users']})\n"
               f"📋 الحملات: {stats['total_campaigns']} (نشطة: {stats['active_campaigns']}, مكتملة: {stats['completed_campaigns']})\n"
               f"✅ المهام المكتملة: {stats['approved_tasks']}, المرفوضة: {stats['rejected_tasks']}\n"
               f"💰 الإيداعات: {stats['total_deposits']}\n"
               f"💸 السحوبات: {stats['total_withdrawals']}\n"
               f"💎 العمولات: {stats['total_commission']}\n"
               f"🔒 الأرصدة المحجوزة: {stats['total_locked']}\n"
               f"⏳ المكافآت المعلقة: {stats['total_pending_rewards']}\n"
               f"📦 ميزانية الحملات المحجوزة: {stats['total_campaign_reserved']}")
        bot.edit_message_text(txt, call.message.chat.id, call.message.message_id, reply_markup=admin_panel_keyboard())
    elif action == 'tasks':
        if not AdminService.can(admin_id, 'review_tasks'):
            bot.answer_callback_query(call.id, "لا تملك صلاحية")
            return
        pending = Database.fetch_all(
            """SELECT t.id, u.username, c.platform, c.target_url, t.reward_amount, s.telegram_file_id
               FROM tasks t
               JOIN users u ON t.executor_id=u.user_id
               JOIN campaigns c ON t.campaign_id=c.id
               LEFT JOIN task_submissions s ON s.task_id=t.id AND s.status='pending'
               WHERE t.status='submitted' LIMIT 10""")
        if not pending:
            bot.answer_callback_query(call.id, "لا توجد مهام للمراجعة")
            return
        for task in pending:
            kb = types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("✅ قبول", callback_data=f"approve_{task['id']}"),
                   types.InlineKeyboardButton("❌ رفض", callback_data=f"reject_{task['id']}"))
            if task['telegram_file_id']:
                bot.send_photo(call.message.chat.id, task['telegram_file_id'],
                               caption=f"مهمة #{task['id']}\nالمستخدم: @{task['username']}\nالمنصة: {task['platform']}\nالمكافأة: {task['reward_amount']}",
                               reply_markup=kb)
            else:
                bot.send_message(call.message.chat.id,
                                 f"مهمة #{task['id']}\nالمستخدم: @{task['username']}\nالمنصة: {task['platform']}\nالمكافأة: {task['reward_amount']}",
                                 reply_markup=kb)
    elif action == 'deposits':
        if not AdminService.can(admin_id, 'approve_deposit'):
            bot.answer_callback_query(call.id, "لا تملك صلاحية")
            return
        deposits = Database.fetch_all("SELECT * FROM deposit_requests WHERE status='pending' LIMIT 10")
        if not deposits:
            bot.answer_callback_query(call.id, "لا توجد طلبات إيداع معلقة")
            return
        for dep in deposits:
            kb = types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("✅ قبول", callback_data=f"appdep_{dep['id']}"),
                   types.InlineKeyboardButton("❌ رفض", callback_data=f"rejdep_{dep['id']}"))
            if dep['proof_file_id']:
                bot.send_photo(call.message.chat.id, dep['proof_file_id'],
                               caption=f"طلب إيداع #{dep['id']}\nالمستخدم: {dep['user_id']}\nالمبلغ: {dep['amount']}",
                               reply_markup=kb)
            else:
                bot.send_message(call.message.chat.id,
                                 f"طلب إيداع #{dep['id']}\nالمستخدم: {dep['user_id']}\nالمبلغ: {dep['amount']}",
                                 reply_markup=kb)
    elif action == 'withdrawals':
        if not AdminService.can(admin_id, 'approve_withdrawal'):
            bot.answer_callback_query(call.id, "لا تملك صلاحية")
            return
        withdrawals = Database.fetch_all("SELECT * FROM withdrawal_requests WHERE status='pending' LIMIT 10")
        if not withdrawals:
            bot.answer_callback_query(call.id, "لا توجد طلبات سحب معلقة")
            return
        for wd in withdrawals:
            kb = types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("✅ تنفيذ", callback_data=f"appwd_{wd['id']}"),
                   types.InlineKeyboardButton("❌ رفض", callback_data=f"rejwd_{wd['id']}"))
            bot.send_message(call.message.chat.id,
                             f"طلب سحب #{wd['id']}\nالمستخدم: {wd['user_id']}\nالمبلغ: {wd['amount']}\nالحساب: {wd['account_number']}",
                             reply_markup=kb)
    elif action == 'broadcast':
        if not AdminService.can(admin_id, 'broadcast'):
            bot.answer_callback_query(call.id, "لا تملك صلاحية")
            return
        set_user_state(admin_id, 'awaiting_broadcast')
        bot.send_message(call.message.chat.id, "📢 أرسل الرسالة التي تريد إذاعتها:")
    elif action == 'users':
        if not AdminService.can(admin_id, 'ban_user'):
            bot.answer_callback_query(call.id, "لا تملك صلاحية")
            return
        users = Database.fetch_all("SELECT * FROM users LIMIT 10")
        if not users:
            bot.answer_callback_query(call.id, "لا يوجد مستخدمون")
            return
        for u in users:
            kb = types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("⚠️ تحذير", callback_data=f"warnuser_{u['user_id']}"),
                   types.InlineKeyboardButton("⛔ حظر", callback_data=f"banuser_{u['user_id']}"))
            bot.send_message(call.message.chat.id,
                             f"المستخدم: {u['first_name']} (@{u['username']})\nID: {u['user_id']}",
                             reply_markup=kb)
    elif action == 'logs':
        if not AdminService.can(admin_id, 'view_logs'):
            bot.answer_callback_query(call.id, "لا تملك صلاحية")
            return
        logs = Database.fetch_all("SELECT * FROM admin_logs ORDER BY created_at DESC LIMIT 10")
        txt = "📜 آخر سجلات الإدارة:\n\n" + "\n".join([f"{l['created_at']} - {l['action_type']} - {l['description']}" for l in logs])
        bot.edit_message_text(txt, call.message.chat.id, call.message.message_id, reply_markup=admin_panel_keyboard())
    elif action == 'bans':
        if not AdminService.can(admin_id, 'unban_user'):
            bot.answer_callback_query(call.id, "لا تملك صلاحية")
            return
        banned = Database.fetch_all("SELECT * FROM users WHERE is_banned=1 LIMIT 10")
        if not banned:
            bot.answer_callback_query(call.id, "لا يوجد محظورون")
            return
        for u in banned:
            kb = types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("🔓 فك الحظر", callback_data=f"unbanuser_{u['user_id']}"))
            bot.send_message(call.message.chat.id,
                             f"المحظور: {u['first_name']} (@{u['username']})\nالسبب: {u['ban_reason']}",
                             reply_markup=kb)
    elif action == 'settings':
        if not AdminService.can(admin_id, 'change_settings'):
            bot.answer_callback_query(call.id, "لا تملك صلاحية")
            return
        settings = {
            'commission_rate': SettingsService.get('commission_rate'),
            'compensation_rate': SettingsService.get('compensation_rate'),
            'pending_reward_hours': SettingsService.get('pending_reward_hours'),
            'min_withdrawal': SettingsService.get('min_withdrawal'),
            'max_withdrawal': SettingsService.get('max_withdrawal'),
            'max_active_tasks': SettingsService.get('max_active_tasks'),
            'task_timeout_hours': SettingsService.get('task_timeout_hours'),
            'auto_ban_warning_count': SettingsService.get('auto_ban_warning_count'),
        }
        txt = "⚙️ الإعدادات الحالية:\n\n" + "\n".join([f"{k}: {v}" for k, v in settings.items()])
        kb = types.InlineKeyboardMarkup(row_width=2)
        for key in settings.keys():
            kb.add(types.InlineKeyboardButton(f"تعديل {key}", callback_data=f"editset_{key}"))
        kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_stats"))
        bot.edit_message_text(txt, call.message.chat.id, call.message.message_id, reply_markup=kb)
    elif action == 'payment_methods':
        if not AdminService.can(admin_id, 'add_payment_method'):
            bot.answer_callback_query(call.id, "لا تملك صلاحية")
            return
        methods = Database.fetch_all("SELECT * FROM payment_methods")
        txt = "💳 طرق الدفع:\n\n" + "\n".join([f"{m['id']} - {m['method_name']} - {'مفعل' if m['is_active'] else 'معطل'}" for m in methods])
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(types.InlineKeyboardButton("➕ إضافة", callback_data="add_pm"),
               types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_stats"))
        bot.edit_message_text(txt, call.message.chat.id, call.message.message_id, reply_markup=kb)
    
    bot.answer_callback_query(call.id)

# Callbacks for approval/rejection with permission checks
@bot.callback_query_handler(func=lambda call: call.data.startswith('approve_'))
def admin_approve_task(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'review_tasks'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    task_id = int(call.data.split('_')[1])
    ok, msg = CampaignService.approve_task(task_id, admin_id)
    bot.answer_callback_query(call.id, msg)
    if ok:
        task = Database.fetch_one("SELECT executor_id, reward_amount FROM tasks WHERE id=%s", (task_id,))
        try:
            bot.send_message(task['executor_id'], f"✅ تمت الموافقة على مهمتك!\n💰 المكافأة: {task['reward_amount']} (معلقة)")
        except:
            pass

@bot.callback_query_handler(func=lambda call: call.data.startswith('reject_'))
def admin_reject_task(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'review_tasks'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    task_id = int(call.data.split('_')[1])
    set_user_state(admin_id, 'awaiting_reject_reason', {'task_id': task_id})
    bot.send_message(call.message.chat.id, "أرسل سبب الرفض:")
    bot.answer_callback_query(call.id)

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_reject_reason')
def reject_reason_received(message):
    admin_id = message.from_user.id
    state = get_user_state(admin_id)
    reason = message.text
    task_id = state['data']['task_id']
    ok, msg = CampaignService.reject_task(task_id, admin_id, reason)
    clear_user_state(admin_id)
    bot.send_message(message.chat.id, msg)

@bot.callback_query_handler(func=lambda call: call.data.startswith('appdep_'))
def admin_approve_deposit(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'approve_deposit'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    dep_id = int(call.data.split('_')[1])
    ok, msg = PaymentService.approve_deposit(dep_id, admin_id)
    bot.answer_callback_query(call.id, msg)

@bot.callback_query_handler(func=lambda call: call.data.startswith('rejdep_'))
def admin_reject_deposit(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'reject_deposit'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    dep_id = int(call.data.split('_')[1])
    set_user_state(admin_id, 'awaiting_reject_deposit_reason', {'dep_id': dep_id})
    bot.send_message(call.message.chat.id, "أرسل سبب الرفض:")
    bot.answer_callback_query(call.id)

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_reject_deposit_reason')
def reject_deposit_reason(message):
    admin_id = message.from_user.id
    state = get_user_state(admin_id)
    reason = message.text
    dep_id = state['data']['dep_id']
    ok, msg = PaymentService.reject_deposit(dep_id, admin_id, reason)
    clear_user_state(admin_id)
    bot.send_message(message.chat.id, msg)

@bot.callback_query_handler(func=lambda call: call.data.startswith('appwd_'))
def admin_approve_withdrawal(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'approve_withdrawal'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    wd_id = int(call.data.split('_')[1])
    ok, msg = PaymentService.approve_withdrawal(wd_id, admin_id)
    bot.answer_callback_query(call.id, msg)

@bot.callback_query_handler(func=lambda call: call.data.startswith('rejwd_'))
def admin_reject_withdrawal(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'reject_withdrawal'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    wd_id = int(call.data.split('_')[1])
    set_user_state(admin_id, 'awaiting_reject_withdraw_reason', {'wd_id': wd_id})
    bot.send_message(call.message.chat.id, "أرسل سبب الرفض:")
    bot.answer_callback_query(call.id)

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_reject_withdraw_reason')
def reject_withdraw_reason(message):
    admin_id = message.from_user.id
    state = get_user_state(admin_id)
    reason = message.text
    wd_id = state['data']['wd_id']
    ok, msg = PaymentService.reject_withdrawal(wd_id, admin_id, reason)
    clear_user_state(admin_id)
    bot.send_message(message.chat.id, msg)

@bot.callback_query_handler(func=lambda call: call.data.startswith('banuser_'))
def admin_ban_user(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'ban_user'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    target_id = int(call.data.split('_')[1])
    set_user_state(admin_id, 'awaiting_ban_reason', {'target_id': target_id})
    bot.send_message(call.message.chat.id, "أرسل سبب الحظر:")
    bot.answer_callback_query(call.id)

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_ban_reason')
def ban_reason_received(message):
    admin_id = message.from_user.id
    state = get_user_state(admin_id)
    reason = message.text
    target_id = state['data']['target_id']
    try:
        AdminService.ban_user(admin_id, target_id, reason)
        bot.send_message(message.chat.id, "تم الحظر.")
    except Exception as e:
        logger.exception("Ban user error")
        bot.send_message(message.chat.id, "حدث خطأ.")
    clear_user_state(admin_id)

@bot.callback_query_handler(func=lambda call: call.data.startswith('unbanuser_'))
def admin_unban_user(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'unban_user'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    target_id = int(call.data.split('_')[1])
    try:
        AdminService.unban_user(admin_id, target_id)
        bot.answer_callback_query(call.id, "تم فك الحظر")
    except Exception as e:
        logger.exception("Unban error")
        bot.answer_callback_query(call.id, "خطأ")

@bot.callback_query_handler(func=lambda call: call.data.startswith('warnuser_'))
def admin_warn_user(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'warn_user'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    target_id = int(call.data.split('_')[1])
    set_user_state(admin_id, 'awaiting_warn_reason', {'target_id': target_id})
    bot.send_message(call.message.chat.id, "أرسل سبب التحذير:")
    bot.answer_callback_query(call.id)

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_warn_reason')
def warn_reason_received(message):
    admin_id = message.from_user.id
    state = get_user_state(admin_id)
    reason = message.text
    target_id = state['data']['target_id']
    try:
        AdminService.warn_user(admin_id, target_id, reason)
        bot.send_message(message.chat.id, "تم التحذير.")
    except Exception as e:
        logger.exception("Warn user error")
        bot.send_message(message.chat.id, "حدث خطأ.")
    clear_user_state(admin_id)

# Settings editing
@bot.callback_query_handler(func=lambda call: call.data.startswith('editset_'))
def edit_setting_start(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'change_settings'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    key = call.data.split('_')[1]
    set_user_state(admin_id, 'awaiting_setting_value', {'key': key})
    bot.send_message(call.message.chat.id, f"أرسل القيمة الجديدة لـ {key}:")
    bot.answer_callback_query(call.id)

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_setting_value')
def setting_value_received(message):
    admin_id = message.from_user.id
    state = get_user_state(admin_id)
    key = state['data']['key']
    value_str = message.text.strip()
    # Validate and convert
    if key in ['commission_rate', 'compensation_rate', 'min_withdrawal', 'max_withdrawal']:
        try:
            value = Decimal(value_str)
        except:
            bot.send_message(message.chat.id, "قيمة غير صحيحة")
            clear_user_state(admin_id)
            return
    elif key in ['pending_reward_hours', 'max_active_tasks', 'task_timeout_hours', 'auto_ban_warning_count']:
        try:
            value = int(value_str)
        except:
            bot.send_message(message.chat.id, "قيمة غير صحيحة")
            clear_user_state(admin_id)
            return
    else:
        value = value_str
    valid, err = SettingsService.validate(key, value)
    if not valid:
        bot.send_message(message.chat.id, err)
        clear_user_state(admin_id)
        return
    SettingsService.set(key, value, updated_by=admin_id)
    bot.send_message(message.chat.id, f"تم تحديث {key} إلى {value}")
    clear_user_state(admin_id)

# Payment methods management
@bot.callback_query_handler(func=lambda call: call.data == 'add_pm')
def add_payment_method_start(call):
    admin_id = call.from_user.id
    if not AdminService.can(admin_id, 'add_payment_method'):
        bot.answer_callback_query(call.id, "لا تملك صلاحية")
        return
    set_user_state(admin_id, 'awaiting_pm_name')
    bot.send_message(call.message.chat.id, "أرسل اسم الطريقة:")
    bot.answer_callback_query(call.id)

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_pm_name')
def pm_name_received(message):
    admin_id = message.from_user.id
    state = get_user_state(admin_id)
    state['data']['name'] = message.text
    set_user_state(admin_id, 'awaiting_pm_details', state['data'])
    bot.send_message(message.chat.id, "أرسل تفاصيل الحساب:")

@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_pm_details')
def pm_details_received(message):
    admin_id = message.from_user.id
    state = get_user_state(admin_id)
    name = state['data']['name']
    details = message.text
    Database.execute(
        "INSERT INTO payment_methods (method_name, method_code, account_details, instructions) VALUES (%s,%s,%s,'')",
        (name, name.lower().replace(' ', '_'), details))
    clear_user_state(admin_id)
    bot.send_message(message.chat.id, "تمت الإضافة.")

# ==================== Broadcast handler ====================
@bot.message_handler(func=lambda m: get_user_state(m.from_user.id) and get_user_state(m.from_user.id)['action'] == 'awaiting_broadcast')
def broadcast_received(message):
    admin_id = message.from_user.id
    if not AdminService.can(admin_id, 'broadcast'):
        bot.send_message(message.chat.id, "لا تملك صلاحية")
        return
    text = message.text
    users = Database.fetch_all("SELECT user_id FROM users WHERE is_banned=0")
    sent = 0
    failed = 0
    broadcast_id = Database.execute(
        "INSERT INTO broadcasts (admin_id, message_text, status) VALUES (%s,%s,'sending')",
        (admin_id, text))
    for u in users:
        try:
            bot.send_message(u['user_id'], text)
            sent += 1
            time.sleep(0.05)  # avoid flood
        except telebot.apihelper.ApiException as e:
            if e.result.status_code == 429:
                retry_after = e.result.json().get('parameters', {}).get('retry_after', 30)
                logger.warning(f"Flood wait {retry_after}s")
                time.sleep(retry_after)
                try:
                    bot.send_message(u['user_id'], text)
                    sent += 1
                except Exception as e2:
                    failed += 1
            else:
                failed += 1
        except Exception as e:
            failed += 1
    Database.execute(
        "UPDATE broadcasts SET sent_count=%s, failed_count=%s, status='completed', completed_at=NOW() WHERE id=%s",
        (sent, failed, broadcast_id))
    clear_user_state(admin_id)
    bot.send_message(message.chat.id, f"📢 اكتمل الإرسال.\n✅ ناجح: {sent}\n❌ فشل: {failed}")

# ==================== Background Worker ====================
def background_jobs():
    while True:
        try:
            # 1. Release pending rewards that are due
            pending = Database.fetch_all(
                """SELECT pr.*, c.platform
                   FROM pending_rewards pr
                   JOIN tasks t ON pr.task_id = t.id
                   JOIN campaigns c ON t.campaign_id = c.id
                   WHERE pr.status='pending' AND pr.release_at <= NOW()""")
            for pr in pending:
                try:
                    if pr['platform'] == 'telegram':
                        # Re-verify membership
                        task = Database.fetch_one("SELECT executor_id FROM tasks WHERE id=%s", (pr['task_id'],))
                        campaign = Database.fetch_one("SELECT target_url FROM campaigns WHERE id=(SELECT campaign_id FROM tasks WHERE id=%s)", (pr['task_id'],))
                        if not task or not campaign:
                            continue
                        m = re.search(r't\.me/([a-zA-Z0-9_]+)', campaign['target_url'])
                        if m:
                            channel = m.group(1)
                        else:
                            m = re.search(r'@([a-zA-Z0-9_]+)', campaign['target_url'])
                            if m:
                                channel = m.group(1)
                            else:
                                continue
                        try:
                            member = bot.get_chat_member(f"@{channel}", task['executor_id'])
                            if member.status in ['creator', 'administrator', 'member']:
                                WalletService.release_pending_reward(pr['id'])
                            else:
                                WalletService.cancel_pending_reward(pr['id'], "membership_removed")
                        except Exception as e:
                            logger.error(f"Verification error for pending {pr['id']}: {e}")
                            # don't cancel on API error, will retry next cycle
                    else:
                        WalletService.release_pending_reward(pr['id'])
                except Exception as e:
                    logger.exception(f"Error processing pending reward {pr['id']}")
            # 2. Expire old tasks
            Database.execute(
                """UPDATE tasks SET status='expired'
                   WHERE status='assigned' AND assigned_at < NOW() - INTERVAL %s HOUR""",
                (SettingsService.get('task_timeout_hours'),))
            # 3. Cleanup stale user states (in-memory) - not needed
        except Exception as e:
            logger.exception("Background job error")
        time.sleep(60)

# ==================== Statistics ====================
def get_statistics():
    stats = {}
    stats['total_users'] = Database.fetch_one("SELECT COUNT(*) as c FROM users")['c']
    stats['banned_users'] = Database.fetch_one("SELECT COUNT(*) as c FROM users WHERE is_banned=1")['c']
    stats['total_campaigns'] = Database.fetch_one("SELECT COUNT(*) as c FROM campaigns")['c']
    stats['active_campaigns'] = Database.fetch_one("SELECT COUNT(*) as c FROM campaigns WHERE status='active'")['c']
    stats['completed_campaigns'] = Database.fetch_one("SELECT COUNT(*) as c FROM campaigns WHERE status='completed'")['c']
    stats['total_tasks'] = Database.fetch_one("SELECT COUNT(*) as c FROM tasks")['c']
    stats['approved_tasks'] = Database.fetch_one("SELECT COUNT(*) as c FROM tasks WHERE status='approved'")['c']
    stats['rejected_tasks'] = Database.fetch_one("SELECT COUNT(*) as c FROM tasks WHERE status='rejected'")['c']
    stats['expired_tasks'] = Database.fetch_one("SELECT COUNT(*) as c FROM tasks WHERE status='expired'")['c']
    stats['total_deposits'] = Database.fetch_one("SELECT COALESCE(SUM(amount),0) as s FROM wallet_transactions WHERE transaction_type='deposit'")['s']
    stats['total_withdrawals'] = Database.fetch_one("SELECT COALESCE(SUM(amount),0) as s FROM wallet_transactions WHERE transaction_type='withdrawal_complete'")['s']
    stats['total_pending_rewards'] = Database.fetch_one("SELECT COALESCE(SUM(amount),0) as s FROM pending_rewards WHERE status='pending'")['s']
    stats['total_locked'] = Database.fetch_one("SELECT COALESCE(SUM(locked_balance),0) as s FROM wallets")['s']
    stats['total_campaign_reserved'] = Database.fetch_one("SELECT COALESCE(SUM(remaining_amount),0) as s FROM campaign_budget_reservations WHERE status='active'")['s']
    stats['total_commission'] = Database.fetch_one("SELECT COALESCE(SUM(amount),0) as s FROM platform_ledger WHERE transaction_type='commission'")['s']
    stats['platform_profit'] = stats['total_commission']  # actual profit is commission; we ignore deposits - withdrawals
    return stats

# ==================== Database Schema initialization ====================
def init_db():
    tables = [
        """CREATE TABLE IF NOT EXISTS users (
            user_id BIGINT PRIMARY KEY,
            username VARCHAR(255),
            first_name VARCHAR(255),
            last_name VARCHAR(255),
            is_banned BOOLEAN DEFAULT FALSE,
            ban_reason TEXT,
            banned_at TIMESTAMP NULL,
            banned_by BIGINT,
            warnings_count INT DEFAULT 0,
            fraud_score INT DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS admins (
            id INT AUTO_INCREMENT PRIMARY KEY,
            user_id BIGINT UNIQUE NOT NULL,
            role ENUM('super_admin','admin','moderator','finance') DEFAULT 'admin',
            is_active BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS wallets (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            user_id BIGINT UNIQUE NOT NULL,
            available_balance DECIMAL(15,4) DEFAULT 0,
            pending_balance DECIMAL(15,4) DEFAULT 0,
            locked_balance DECIMAL(15,4) DEFAULT 0,
            total_earned DECIMAL(15,4) DEFAULT 0,
            total_spent DECIMAL(15,4) DEFAULT 0,
            total_deposited DECIMAL(15,4) DEFAULT 0,
            total_withdrawn DECIMAL(15,4) DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS wallet_transactions (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            wallet_id BIGINT NOT NULL,
            user_id BIGINT NOT NULL,
            transaction_type VARCHAR(50) NOT NULL,
            amount DECIMAL(15,4) NOT NULL,
            balance_before DECIMAL(15,4) NOT NULL,
            balance_after DECIMAL(15,4) NOT NULL,
            reference_type VARCHAR(50),
            reference_id BIGINT,
            description TEXT,
            metadata JSON,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (wallet_id) REFERENCES wallets(id) ON DELETE CASCADE,
            FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
            INDEX idx_wt_user (user_id),
            INDEX idx_wt_wallet (wallet_id),
            INDEX idx_wt_type (transaction_type),
            INDEX idx_wt_created (created_at),
            INDEX idx_wt_ref (reference_type, reference_id)
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS payment_methods (
            id INT AUTO_INCREMENT PRIMARY KEY,
            method_name VARCHAR(100) NOT NULL,
            method_code VARCHAR(50) UNIQUE NOT NULL,
            account_details TEXT NOT NULL,
            instructions TEXT,
            is_active BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS deposit_requests (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            user_id BIGINT NOT NULL,
            payment_method_id INT NOT NULL,
            amount DECIMAL(15,4) NOT NULL,
            status ENUM('pending','approved','rejected','expired') DEFAULT 'pending',
            proof_file_id VARCHAR(255),
            admin_note TEXT,
            rejection_reason TEXT,
            processed_by BIGINT,
            processed_at TIMESTAMP NULL,
            idempotency_key VARCHAR(100) UNIQUE NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
            FOREIGN KEY (payment_method_id) REFERENCES payment_methods(id),
            INDEX idx_deposit_status (status, created_at)
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS withdrawal_requests (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            user_id BIGINT NOT NULL,
            payment_method_id INT NOT NULL,
            amount DECIMAL(15,4) NOT NULL,
            account_number VARCHAR(255) NOT NULL,
            account_holder_name VARCHAR(255),
            status ENUM('pending','approved','rejected','failed','cancelled') DEFAULT 'pending',
            admin_note TEXT,
            rejection_reason TEXT,
            processed_by BIGINT,
            processed_at TIMESTAMP NULL,
            idempotency_key VARCHAR(100) UNIQUE NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
            FOREIGN KEY (payment_method_id) REFERENCES payment_methods(id),
            INDEX idx_withdrawal_status (status, created_at)
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS campaigns (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            advertiser_id BIGINT NOT NULL,
            platform VARCHAR(50) NOT NULL,
            task_type VARCHAR(50) NOT NULL,
            target_url TEXT NOT NULL,
            target_description TEXT,
            required_count INT NOT NULL,
            compensation_count INT NOT NULL,
            reward_per_task DECIMAL(15,4) NOT NULL,
            base_cost DECIMAL(15,4) NOT NULL,
            commission_amount DECIMAL(15,4) NOT NULL,
            compensation_budget DECIMAL(15,4) NOT NULL,
            total_budget DECIMAL(15,4) NOT NULL,
            status ENUM('draft','pending_payment','active','paused','completed','cancelled','expired') DEFAULT 'draft',
            completed_tasks INT DEFAULT 0,
            approved_tasks INT DEFAULT 0,
            rejected_tasks INT DEFAULT 0,
            starts_at TIMESTAMP NULL,
            ends_at TIMESTAMP NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            FOREIGN KEY (advertiser_id) REFERENCES users(user_id) ON DELETE CASCADE,
            INDEX idx_campaigns_status (status, created_at)
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS tasks (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            campaign_id BIGINT NOT NULL,
            executor_id BIGINT NOT NULL,
            status ENUM('available','assigned','submitted','under_review','approved','rejected','expired','cancelled') DEFAULT 'assigned',
            assigned_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            submitted_at TIMESTAMP NULL,
            reviewed_at TIMESTAMP NULL,
            reviewed_by BIGINT,
            rejection_reason TEXT,
            reward_amount DECIMAL(15,4) NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            FOREIGN KEY (campaign_id) REFERENCES campaigns(id) ON DELETE CASCADE,
            FOREIGN KEY (executor_id) REFERENCES users(user_id) ON DELETE CASCADE,
            UNIQUE KEY unique_task_per_campaign_user (campaign_id, executor_id),
            INDEX idx_tasks_executor_status (executor_id, status),
            INDEX idx_tasks_campaign_status (campaign_id, status)
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS task_submissions (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            task_id BIGINT NOT NULL,
            user_id BIGINT NOT NULL,
            proof_type ENUM('screenshot','photo','video','text') DEFAULT 'screenshot',
            telegram_file_id VARCHAR(255),
            caption TEXT,
            status ENUM('pending','approved','rejected') DEFAULT 'pending',
            submitted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            reviewed_at TIMESTAMP NULL,
            reviewed_by BIGINT,
            rejection_reason TEXT,
            FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE,
            FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
            INDEX idx_submissions_task_status (task_id, status)
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS pending_rewards (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            user_id BIGINT NOT NULL,
            wallet_id BIGINT NOT NULL,
            task_id BIGINT NOT NULL,
            amount DECIMAL(15,4) NOT NULL,
            status ENUM('pending','released','cancelled','expired') DEFAULT 'pending',
            approved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            release_at TIMESTAMP NOT NULL,
            released_at TIMESTAMP NULL,
            idempotency_key VARCHAR(100) UNIQUE NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
            FOREIGN KEY (wallet_id) REFERENCES wallets(id) ON DELETE CASCADE,
            FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE,
            UNIQUE KEY unique_pending_reward_task (task_id),
            INDEX idx_pending_rewards_status_release (status, release_at)
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS fraud_events (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            user_id BIGINT NOT NULL,
            task_id BIGINT,
            campaign_id BIGINT,
            event_type VARCHAR(50) NOT NULL,
            severity VARCHAR(20) DEFAULT 'medium',
            description TEXT,
            metadata JSON,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
            FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE SET NULL,
            FOREIGN KEY (campaign_id) REFERENCES campaigns(id) ON DELETE SET NULL
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS user_warnings (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            user_id BIGINT NOT NULL,
            admin_id BIGINT NOT NULL,
            reason TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
            FOREIGN KEY (admin_id) REFERENCES users(user_id) ON DELETE CASCADE
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS admin_logs (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            admin_id BIGINT NULL,
            action_type VARCHAR(100) NOT NULL,
            target_type VARCHAR(50),
            target_id BIGINT,
            description TEXT,
            metadata JSON,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            INDEX idx_admin_logs_admin (admin_id),
            INDEX idx_admin_logs_action (action_type),
            INDEX idx_admin_logs_created (created_at)
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS broadcasts (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            admin_id BIGINT NOT NULL,
            message_text TEXT NOT NULL,
            sent_count INT DEFAULT 0,
            failed_count INT DEFAULT 0,
            status ENUM('pending','sending','completed','failed') DEFAULT 'pending',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            completed_at TIMESTAMP NULL,
            FOREIGN KEY (admin_id) REFERENCES users(user_id) ON DELETE CASCADE
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS settings (
            id INT AUTO_INCREMENT PRIMARY KEY,
            setting_key VARCHAR(100) UNIQUE NOT NULL,
            setting_value TEXT NOT NULL,
            setting_type VARCHAR(20) DEFAULT 'string',
            description TEXT,
            updated_by BIGINT,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS campaign_budget_reservations (
            id INT AUTO_INCREMENT PRIMARY KEY,
            campaign_id BIGINT UNIQUE NOT NULL,
            advertiser_id BIGINT NOT NULL,
            reserved_amount DECIMAL(15,4) NOT NULL,
            spent_amount DECIMAL(15,4) DEFAULT 0,
            remaining_amount DECIMAL(15,4) NOT NULL,
            refunded_amount DECIMAL(15,4) DEFAULT 0,
            status ENUM('active','refunded','exhausted') DEFAULT 'active',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            FOREIGN KEY (campaign_id) REFERENCES campaigns(id) ON DELETE CASCADE,
            FOREIGN KEY (advertiser_id) REFERENCES users(user_id) ON DELETE CASCADE
        ) ENGINE=InnoDB""",
        """CREATE TABLE IF NOT EXISTS platform_ledger (
            id INT AUTO_INCREMENT PRIMARY KEY,
            transaction_type VARCHAR(50) NOT NULL,
            amount DECIMAL(15,4) NOT NULL,
            reference_type VARCHAR(50),
            reference_id BIGINT,
            description TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        ) ENGINE=InnoDB"""
    ]
    for table_sql in tables:
        Database.execute(table_sql)
    # Insert default settings only if not present
    for key, default in SettingsService.DEFAULTS.items():
        if Database.fetch_one("SELECT setting_key FROM settings WHERE setting_key=%s", (key,)) is None:
            SettingsService.set(key, default)
    # Insert default payment methods if none
    if not Database.fetch_one("SELECT COUNT(*) as cnt FROM payment_methods")['cnt']:
        Database.execute("INSERT INTO payment_methods (method_name, method_code, account_details, instructions) VALUES "
                         "('زين كاش','zain_cash','ضع رقم المحفظة هنا','حول المبلغ وأرسل الإيصال'),"
                         "('آسيا حوالة','asia_hawala','ضع رقم المحفظة هنا','حول المبلغ وأرسل الإيصال'),"
                         "('FIB','fib','ضع رقم الحساب هنا','حول المبلغ وأرسل الإيصال'),"
                         "('رافدين','rafidain','ضع رقم الحساب هنا','حول المبلغ وأرسل الإيصال')")

# ==================== Main ====================
if __name__ == '__main__':
    if not BOT_TOKEN:
        raise ValueError("BOT_TOKEN is missing in .env")
    if not ADMIN_IDS:
        logger.warning("ADMIN_IDS is empty, some admin features won't work")
    init_db()
    # Start background worker
    bg_thread = threading.Thread(target=background_jobs, daemon=True)
    bg_thread.start()
    logger.info("Bot started")
    bot.polling(none_stop=True, interval=0, timeout=20)