from __future__ import annotations

import asyncio
import base64
import datetime as dt
import hashlib
import json
import logging
import random
import re
import time
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Sequence
from zoneinfo import ZoneInfo

import aiohttp
from telethon import Button, TelegramClient, events, functions, types

from .config import Settings
from .database import (
    AIRetryJob,
    Archive,
    DeferredCheckinSuggestion,
    MessageWriteResult,
    StoredMessage,
)
from .health import clear_health, mark_healthy
from .llm import (
    CONTENT_CATEGORIES,
    CheckinSuggestionDecision,
    EventDecision,
    InsightLLM,
    limit_summary_messages,
    render_answer,
)

log = logging.getLogger("tg_insight")

GROUPS_PAGE_SIZE = 8
MAX_SELECTED_SOURCES = 50
DEFAULT_RECENT_MESSAGES = 20
MAX_RECENT_MESSAGES = 50
CONTENT_CLASSIFICATION_MESSAGES = 60
CONTENT_CLASSIFICATION_MAX_CHARS = 12_000
CONTENT_CLASSIFICATION_TTL_DAYS = 7
CONTENT_CLASSIFICATIONS_STATE = "content_classifications"
CONTENT_OVERRIDES_STATE = "content_overrides"
CHECKIN_CONFIGS_STATE = "checkin_configs"
DEFAULT_CHECKIN_TEXT = "签到"
DEFAULT_CHECKIN_HOUR = 0
DEFAULT_CHECKIN_MINUTE = 30
CHECKIN_OFFSET_MIN_MS = 300
CHECKIN_OFFSET_MAX_MS = 800
MAX_CHECKIN_TARGETS = 50
MAX_CHECKIN_TEXT_LENGTH = 1_000
CHECKIN_MAX_ATTEMPTS = 3
CHECKIN_FAILURE_ESCALATION_DAYS = 3
CHECKIN_VERIFY_TIMEOUT_SECONDS = 20
CHECKIN_PRIVATE_POLL_INTERVAL_SECONDS = 1.0
CHECKIN_PRIVATE_POLL_MESSAGE_LIMIT = 12
CHECKIN_HISTORY_LIMIT = 30
CHECKIN_UNVERIFIED_ESCALATION_DAYS = 3
CHECKIN_REPORT_STATE = "last_checkin_report_day"
CHECKIN_REPORT_ENABLED_STATE = "checkin_report_enabled"
CHECKIN_ALERT_STATE = "checkin_alerts"
ALERT_FEEDBACK_STATE = "alert_feedback"
ALERT_IGNORED_TOPICS_STATE = "alert_ignored_topics"
CHECKIN_SUGGESTION_STATE = "checkin_suggestions"
CHECKIN_SUGGESTION_IGNORES_STATE = "checkin_suggestion_ignores"
TOPIC_SUBSCRIPTIONS_STATE = "topic_subscriptions"
DIGEST_CURSORS_STATE = "digest_cursors"
LANGUAGE_STATE = "bot_language"
CHECKIN_SUGGESTION_REPLY_WAIT_SECONDS = 12
CHECKIN_SUGGESTION_STATUS_URL = "https://status.input.im/api/status"
CHECKIN_SUGGESTION_STATUS_TIMEOUT_SECONDS = 8
CHECKIN_SUGGESTION_STATUS_MAX_AGE_SECONDS = 15 * 60
CHECKIN_SUGGESTION_RETRY_INITIAL_SECONDS = 30
CHECKIN_SUGGESTION_RETRY_MAX_SECONDS = 15 * 60
_CHECKIN_SUGGESTION_BACKOFF_ATTEMPTS = 6
CHECKIN_SUGGESTION_MAX_AGE = dt.timedelta(hours=24)
CHECKIN_SUGGESTION_DEFERRED_MAX_AGE = dt.timedelta(days=7)
AI_RETRY_MAX_AGE = dt.timedelta(days=7)
SYNC_RECONCILE_INTERVAL_SECONDS = 10 * 60
SYNC_RECONCILE_MESSAGE_LIMIT = 200
SYNC_RECONCILE_MAX_BACKOFF_SECONDS = 60 * 60
SYNC_RECONCILE_TRANSIENT_ERROR_NAMES = frozenset(
    {"PersistentTimestampOutdatedError", "FloodWaitError", "TimeoutError", "ServerError"}
)
HEALTH_HEARTBEAT_INTERVAL_SECONDS = 15
CHECKIN_SUCCESS_KEYWORDS = (
    "签到成功",
    "已签到",
    "签到完成",
    "签到奖励",
    "今日签到",
    "连续签到",
    "获得积分",
    "获得奖励",
    "签到成功啦",
    "恭喜签到",
    "打卡成功",
    "打卡完成",
    "成功打卡",
    "成功签到",
    "签到已完成",
    "签到通过",
    "签到领取",
    "领取签到奖励",
    "签到积分",
    "签到金币",
    "签到经验",
    "check-in complete",
    "check in complete",
    "check-in successful",
    "check in successful",
    "checked in",
)
CHECKIN_FAILURE_KEYWORDS = (
    "签到失败", "签到未成功", "操作失败", "请稍后重试", "无权限", "已过期",
    "check-in failed", "check in failed",
)
ALERT_EVENT_HINTS = (
    "服务中断", "系统宕机", "安全漏洞", "数据泄露", "账户被盗", "资产风险", "封禁",
    "关停", "下架", "紧急维护", "政策调整", "价格调整", "报名截止", "重大公告",
)
ALERT_KEYWORDS_DEFAULT = (
    "服务中断,系统宕机,安全漏洞,数据泄露,账户被盗,资产风险,封禁,关停,下架,"
    "紧急维护,政策调整,价格调整,报名截止,重大公告"
)
ALERT_CONTEXT_MESSAGES = 12
ALERT_MAX_MESSAGE_AGE = dt.timedelta(minutes=45)
ALERT_TOPIC_COOLDOWN = dt.timedelta(hours=1)
ALERT_MIN_CANDIDATE_LENGTH = 16
ALERT_NOISE_MARKERS = (
    "有人知道", "请问", "求问", "怎么", "是否", "有没有", "听说", "据说", "传闻",
    "例行", "周报", "日报", "活动预告", "教程", "闲聊", "讨论", "复盘", "回顾",
)
TOPIC_SUBSCRIPTION_COOLDOWN = dt.timedelta(minutes=30)
MAX_TOPIC_SUBSCRIPTIONS = 20
CHECKIN_COMMAND_PATTERN = re.compile(
    r"(?<![a-z0-9_])/(?:qd|checkin)(?:@[a-z0-9_]{5,})?(?![a-z0-9_])", re.IGNORECASE
)


_EN_TRANSLATIONS = (
    ("请选择语言", "Choose a language"),
    ("选择语言", "Choose language"),
    ("中文", "Chinese"),
    ("英文", "English"),
    ("语言已切换为中文。", "Language switched to Chinese."),
    ("语言已切换为 English。", "Language switched to English."),
    ("语言设置", "Language settings"),
    ("可用命令：", "Available commands:"),
    ("分页多选要归档的已加入群组", "Paginated selection of joined groups to archive"),
    ("选择群组并读取最近消息", "Choose a group and read recent messages"),
    ("查询已归档的群聊历史", "Query archived group history"),
    ("立即生成过去 24 小时摘要", "Generate a summary of the last 24 hours"),
    ("识别内容类型并排除成人群摘要", "Classify content and exclude adult groups from summaries"),
    ("管理自动签到", "Manage automatic check-ins"),
    ("配置重大事件提醒", "Configure major-event alerts"),
    ("管理关键词话题订阅", "Manage keyword topic subscriptions"),
    ("重新扫描群组和机器人", "Rescan groups and bots"),
    ("导出不含凭据的消息数据库", "Export the message database without credentials"),
    ("设置每日推送时间和开关", "Set the daily delivery time and toggle"),
    ("查看归档和定时任务状态", "View archive and scheduler status"),
    ("手动重试等待中的签到识别", "Manually retry pending check-in analysis"),
    ("也可以直接私聊发送问题。群组选择和最近消息仅在私聊中可用。", "You can also send a question directly. Group selection and recent messages are available in private chat only."),
    ("无权访问。", "Access denied."),
    ("请私聊机器人使用此命令。", "Please use this command in a private chat with the bot."),
    ("正在生成过去 24 小时摘要...", "Generating the summary for the last 24 hours..."),
    ("暂无选择的归档群，使用 /groups 添加。", "No archived groups selected. Use /groups to add one."),
    ("正在重新扫描 Telegram 对话列表...", "Rescanning Telegram dialogs..."),
    ("扫描完成：发现", "Scan complete: found"),
    ("个可签到群组或机器人。", " check-in groups or bots."),
    ("正在生成一致性数据库备份，请稍候...", "Creating a consistent database backup, please wait..."),
    ("备份失败，请检查服务日志。", "Backup failed. Check the service logs."),
    ("正在检索历史消息...", "Searching archived messages..."),
    ("查询失败，已加入 AI 重试队列；模型恢复后会自动重试。", "The query failed and was queued for AI retry; it will retry when the model recovers."),
    ("操作无效，请重新发送命令。", "Invalid action. Please send the command again."),
    ("操作失败，请检查服务日志。", "Action failed. Check the service logs."),
    ("上一页", "Previous"),
    ("下一页", "Next"),
    ("返回", "Back"),
    ("完成", "Done"),
    ("刷新群组和机器人", "Refresh groups and bots"),
    ("添加签到目标", "Add check-in target"),
    ("更改推送时间", "Change delivery time"),
    ("开启每日推送", "Enable daily delivery"),
    ("关闭每日推送", "Disable daily delivery"),
    ("更改签到文本", "Change check-in text"),
    ("更改签到时间", "Change check-in time"),
    ("设置 Topic", "Set topic"),
    ("立即签到", "Check in now"),
    ("移除签到目标", "Remove check-in target"),
    ("查看签到记录", "View check-in history"),
    ("返回列表", "Back to list"),
    ("返回配置", "Back to configuration"),
    ("开启自动签到", "Enable automatic check-in"),
    ("关闭自动签到", "Disable automatic check-in"),
    ("重新分析本页", "Reanalyze this page"),
    ("重新分析所有群", "Reanalyze all groups"),
    ("全选本页", "Select page"),
    ("清除本页", "Clear page"),
    ("选择已保存，后台回填会继续进行。", "Selection saved. Backfill will continue in the background."),
    ("已保存", "Saved"),
    ("已加入归档，后台开始回填。", "Added to archive. Backfill started in the background."),
    ("已取消归档。", "Removed from archive."),
    ("此群由配置固定，不能在机器人中移除。", "This group is fixed by configuration and cannot be removed here."),
    ("摘要排除的成人群", "adult groups excluded from summaries"),
    ("来源群组", "Source groups"),
    ("可选择群组", "Selectable groups"),
    ("后台回填任务", "Background backfill tasks"),
    ("每日推送", "Daily delivery"),
    ("每日摘要", "Daily summary"),
    ("自动签到", "Automatic check-in"),
    ("重大事件提醒", "Major-event alerts"),
    ("话题订阅", "Topic subscriptions"),
    ("AI 模型", "AI model"),
    ("开启", "Enabled"),
    ("关闭", "Disabled"),
    ("尚未签到", "Not checked in yet"),
    ("尚未执行", "Not run yet"),
    ("无", "None"),
    ("主聊天", "Main chat"),
    ("群组", "Group"),
    ("机器人", "Bot"),
    ("请选择", "Please choose"),
    ("每日推送已开启。", "Daily delivery enabled."),
    ("每日推送已关闭。", "Daily delivery disabled."),
    ("重大事件提醒已开启。", "Major-event alerts enabled."),
    ("重大事件提醒已关闭。", "Major-event alerts disabled."),
    ("自动签到已开启。", "Automatic check-in enabled."),
    ("自动签到已关闭。", "Automatic check-in disabled."),
    ("正在生成过去 24 小时摘要...", "Generating the summary for the last 24 hours..."),
    ("正在生成一致性数据库备份，请稍候...", "Creating a consistent database backup, please wait..."),
    ("正在检索历史消息...", "Searching archived messages..."),
    ("正在重新扫描 Telegram 对话列表...", "Rescanning Telegram dialogs..."),
    ("正在重新扫描 Telegram 对话...", "Rescanning Telegram dialogs..."),
    ("正在发送签到...", "Sending check-in..."),
    ("已手动触发", "Manually triggered"),
    ("个待处理 AI 任务的重试。", " pending AI task retries."),
    ("暂无选择的归档群，使用 /groups 添加。", "No archived groups selected. Use /groups to add one."),
    ("该签到目标不存在。", "That check-in target does not exist."),
    ("推送对象：仅当前配置的本人私聊", "Delivery target: your configured private chat only"),
    ("时区固定为 UTC+8。", "The timezone is fixed at UTC+8."),
    ("上次状态：", "Last status: "),
    ("详情：", "Details: "),
    ("文本：", "Text: "),
    ("时间：", "Time: "),
    ("状态：", "Status: "),
    ("关键词：", "Keywords: "),
    ("检测到可复用的签到操作，请确认是否部署。", "Reusable check-in action detected. Confirm deployment."),
    ("源消息", "Source message"),
    ("Bot 回复", "Bot reply"),
    ("AI 判断（高置信）", "AI assessment (high confidence)"),
    ("建议自动发送", "Suggested recurring message"),
    ("来源链接", "Source link"),
    ("同意并部署", "Approve and deploy"),
    ("今天忽略", "Ignore today"),
    ("7 天忽略", "Ignore for 7 days"),
    ("永久忽略", "Ignore permanently"),
    ("忽略此主题", "Ignore this topic"),
    ("重要", "Important"),
    ("反馈已保存。", "Feedback saved."),
    ("订阅已移除。", "Subscription removed."),
    ("添加订阅", "Add subscription"),
    ("修改关键词", "Edit keywords"),
    ("签到目标已添加。", "Check-in target added."),
    ("签到目标已移除。", "Check-in target removed."),
    ("签到日报", "Check-in report"),
    ("自动签到失败", "Automatic check-in failed"),
    ("继续保留", "Keep enabled"),
    ("关闭自动签到", "Disable automatic check-in"),
    ("暂无记录。", "No records."),
    ("暂无可管理的归档群。", "No archived groups to manage."),
    ("未发现可选择的群组或机器人。", "No selectable groups or bots found."),
    ("过去 24 小时没有可参与摘要的归档消息。", "No archived messages are available for the last-24-hour summary."),
    ("正在重新分析本页群组。稍后发送 /content 查看结果。", "Groups on this page are being reanalyzed. Use /content later to view results."),
    ("所有归档群正在后台重新分析。稍后发送 /content 查看结果。", "All archived groups are being reanalyzed in the background. Use /content later to view results."),
)


def _localize_text(text: str, language: str | None) -> str:
    if language != "en" or not text:
        return text
    result = text
    result = re.sub(r"选择归档群组（已选\s*(\d+)\s*个，第\s*(\d+)/(\d+)\s*页）：", r"Select groups to archive (selected \1, Page \2/\3):", result)
    result = re.sub(r"正在读取\s*(.+?)\s*的最近消息\.\.\.", r"Reading recent messages from \1...", result)
    result = re.sub(r"选择要读取最近\s*(\d+)\s*条消息的群组（第\s*(\d+)/(\d+)\s*页）：", r"Choose a group to read the last \1 messages (Page \2/\3):", result)
    for source, target in sorted(_EN_TRANSLATIONS, key=lambda item: len(item[0]), reverse=True):
        result = result.replace(source, target)
    result = result.replace("：", ": ").replace("（", "(").replace("）", ")")
    result = re.sub(r"第\s*(\d+)\s*/\s*(\d+)\s*页", r"Page \1/\2", result)
    result = re.sub(r"第\s*(\d+)\s*页", r"Page \1", result)
    return result


@dataclass(frozen=True)
class SourceChat:
    entity: Any
    chat_id: int
    name: str
    username: str | None
    target_kind: str = "group"


@dataclass(frozen=True)
class AlertRecord:
    sent_at: dt.datetime
    new_information: str


@dataclass
class CheckinSuggestionCandidate:
    chat_id: int
    message_id: int
    source_name: str
    source_username: str | None
    source_sender: str
    source_time: dt.datetime
    source_text: str
    bot_reply: str = ""


@dataclass(frozen=True)
class CheckinRecord:
    day: str
    at: str
    status: str
    detail: str = ""


class CheckinVerificationError(RuntimeError):
    pass


@dataclass(frozen=True)
class CheckinConfig:
    enabled: bool = True
    text: str = DEFAULT_CHECKIN_TEXT
    hour: int = DEFAULT_CHECKIN_HOUR
    minute: int = DEFAULT_CHECKIN_MINUTE
    last_success_day: str = ""
    attempt_day: str = ""
    attempt_count: int = 0
    retry_at: str = ""
    scheduled_for: str = ""
    topic_id: int | None = None
    last_status: str = ""
    last_detail: str = ""
    failure_streak: int = 0
    unverified_streak: int = 0
    history: tuple[CheckinRecord, ...] = ()


class TelegramInsightService:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.archive = Archive(
            settings.database_path,
            settings.archive_max_messages,
            settings.archive_min_free_mb,
            settings.archive_max_bytes,
        )
        self.llm = InsightLLM(
            settings.llm_api_key,
            settings.llm_model,
            settings.llm_base_url,
            settings.llm_fallback_model,
            enabled=settings.ai_enabled,
        )
        self.user = TelegramClient(
            str(settings.user_session), settings.api_id, settings.api_hash
        )
        self.bot = TelegramClient(
            str(settings.bot_session), settings.api_id, settings.api_hash
        )
        self.sources: dict[int, SourceChat] = {}
        self.available_sources: dict[int, SourceChat] = {}
        self.available_checkin_targets: dict[int, SourceChat] = {}
        self._configured_source_ids: set[int] = set()
        self._digest_lock = asyncio.Lock()
        self._source_lock = asyncio.Lock()
        self._content_lock = asyncio.Lock()
        self._checkin_lock = asyncio.Lock()
        self._backfill_tasks: set[asyncio.Task[None]] = set()
        self._classification_tasks: set[asyncio.Task[None]] = set()
        self._pending_schedule_users: set[int] = set()
        self._pending_checkin_text_users: dict[int, int] = {}
        self._pending_checkin_schedule_users: dict[int, int] = {}
        self._pending_checkin_topic_users: dict[int, int] = {}
        self._pending_alert_keywords_users: set[int] = set()
        self._pending_topic_users: dict[int, int] = {}
        self._checkin_waiters: dict[tuple[int, str], asyncio.Future[tuple[str, str]]] = {}
        # Used when Telethon has not populated ``sender`` on a new message.
        self._checkin_sent_message_ids: dict[tuple[int, str], int] = {}
        self._refresh_lock = asyncio.Lock()
        self._alert_tasks: set[asyncio.Task[None]] = set()
        self._alert_last_sent: dict[tuple[int, str], AlertRecord] = {}
        self._alert_feedback: dict[tuple[int, str], str] = {}
        self._alert_lock = asyncio.Lock()
        self._checkin_suggestion_days: set[tuple[int, str]] = set()
        self._checkin_suggestion_candidates: dict[tuple[int, int], CheckinSuggestionCandidate] = {}
        self._checkin_suggestion_tasks: set[asyncio.Task[None]] = set()
        self._checkin_ai_last_status: bool | None = None
        self._ai_retry_last_status: bool | None = None
        self._ai_retry_tasks: set[asyncio.Task[None]] = set()
        self._sync_reconcile_failures: dict[int, int] = {}
        self._sync_reconcile_retry_at: dict[int, float] = {}
        self._user_id: int | None = None
        self._require_language = False

    def _ai_enabled(self) -> bool:
        return bool(getattr(getattr(self, "settings", None), "ai_enabled", True))

    def _prune_ai_retry_state(self, now: dt.datetime) -> None:
        """Expire persisted AI work even while provider calls are disabled."""
        removed = 0
        for saved in self.archive.deferred_checkin_suggestions():
            if _checkin_suggestion_expired(
                saved.source_time, max_age=CHECKIN_SUGGESTION_DEFERRED_MAX_AGE
            ):
                self.archive.delete_deferred_checkin_suggestion(
                    saved.chat_id, saved.message_id
                )
                removed += 1
        for job in self.archive.ai_retry_jobs():
            if _checkin_suggestion_expired(job.created_at, max_age=AI_RETRY_MAX_AGE):
                self.archive.delete_ai_retry_job(job.job_key)
                removed += 1
        if removed:
            log.info("Expired persisted AI work removed count=%d", removed)

    async def run(self) -> None:
        clear_health()
        self._require_language = True
        log.info(
            "Service starting timezone=%s backfill_days=%d summary_time=%02d:%02d",
            self.settings.timezone,
            self.settings.backfill_days,
            self.settings.summary_hour,
            self.settings.summary_minute,
        )
        self.settings.data_dir.mkdir(parents=True, exist_ok=True)
        self.archive.initialize()
        self.llm.output_language = self._language() or "zh"
        await self.user.connect()
        if not await self.user.is_user_authorized():
            raise RuntimeError("Telegram user session is not authorized; run auth first")
        me = await self.user.get_me()
        self._user_id = int(me.id)
        log.info("Telegram user client authorized user_id=%s", self._user_id)

        await self.bot.start(bot_token=self.settings.bot_token)
        log.info("Telegram bot client started")
        await self._discover_source_chats()
        await self._resolve_sources()
        self._register_handlers()
        await self._set_bot_commands()
        # The clients are already connected, so enqueue missed updates only after
        # handlers are installed. This avoids dropping restart-window updates.
        await self.user.catch_up()
        await self.bot.catch_up()

        # Start the liveness heartbeat as soon as both clients are usable. Backfill
        # and content classification can take longer than the health-check start
        # period, so the service is live well before those finish.
        heartbeat = asyncio.create_task(
            self._heartbeat(), name="service-heartbeat"
        )
        user_runner = asyncio.create_task(
            self.user.run_until_disconnected(), name="user-client"
        )
        bot_runner = asyncio.create_task(
            self.bot.run_until_disconnected(), name="bot-client"
        )
        startup = asyncio.create_task(self._startup_work(), name="service-startup")
        startup.add_done_callback(self._finish_startup_task)
        scheduler = asyncio.create_task(self._scheduler(), name="daily-digest")
        reconciler = asyncio.create_task(
            self._sync_reconciler(), name="telegram-reconciliation"
        )
        log.info("Service ready with %d source chats", len(self.sources))
        try:
            done, _ = await asyncio.wait(
                (user_runner, bot_runner, scheduler, reconciler, heartbeat),
                return_when=asyncio.FIRST_COMPLETED,
            )
            completed = next(iter(done))
            exception = completed.exception()
            if exception is not None:
                raise exception
            raise RuntimeError(f"{completed.get_name()} stopped unexpectedly")
        finally:
            log.warning("Service stopping; cancelling background tasks")
            clear_health()
            for task in (
                scheduler,
                reconciler,
                heartbeat,
                user_runner,
                bot_runner,
                startup,
            ):
                task.cancel()
            for task in self._backfill_tasks:
                task.cancel()
            for task in self._classification_tasks:
                task.cancel()
            for task in self._alert_tasks:
                task.cancel()
            for task in self._checkin_suggestion_tasks:
                task.cancel()
            await asyncio.gather(*self._backfill_tasks, return_exceptions=True)
            await asyncio.gather(*self._classification_tasks, return_exceptions=True)
            await asyncio.gather(*self._alert_tasks, return_exceptions=True)
            await asyncio.gather(*self._checkin_suggestion_tasks, return_exceptions=True)
            await asyncio.gather(
                scheduler, reconciler, heartbeat, user_runner, bot_runner, startup,
                return_exceptions=True,
            )
            await self.user.disconnect()
            await self.bot.disconnect()

    async def auth(self, phone: str | None = None) -> None:
        self.settings.data_dir.mkdir(parents=True, exist_ok=True)
        await self.user.start(phone=phone)
        me = await self.user.get_me()
        log.info("Authorized Telegram user id=%s", me.id)
        await self.user.disconnect()

    async def _discover_source_chats(self) -> None:
        self.available_sources.clear()
        self.available_checkin_targets.clear()
        async for dialog in self.user.iter_dialogs():
            if getattr(dialog, "is_group", False):
                source = await self._source_from_entity(dialog.entity, target_kind="group")
                self.available_sources[source.chat_id] = source
                self.available_checkin_targets[source.chat_id] = source
            elif getattr(dialog.entity, "bot", False):
                target = await self._source_from_entity(dialog.entity, target_kind="bot")
                self.available_checkin_targets[target.chat_id] = target
        log.info(
            "Discovered %d joined group chats and %d check-in targets",
            len(self.available_sources),
            len(self.available_checkin_targets),
        )

    async def _source_from_entity(self, entity: Any, target_kind: str = "group") -> SourceChat:
        chat_id = int(await self.user.get_peer_id(entity))
        title = (
            getattr(entity, "title", None)
            or _sender_name(entity)
            or getattr(entity, "username", None)
            or str(chat_id)
        )
        return SourceChat(
            entity=entity,
            chat_id=chat_id,
            name=str(title),
            username=getattr(entity, "username", None),
            target_kind=target_kind,
        )

    async def _resolve_sources(self) -> None:
        self.sources.clear()
        self._configured_source_ids.clear()
        for configured in self.settings.source_chats:
            entity = await self.user.get_entity(configured)
            source = await self._source_from_entity(entity)
            self.available_sources[source.chat_id] = source
            self.available_checkin_targets[source.chat_id] = source
            self.sources[source.chat_id] = source
            self._configured_source_ids.add(source.chat_id)
            log.info("Resolved configured source %s as %s", source.name, source.chat_id)

        for chat_id in _source_ids_from_state(
            self.archive.get_state("selected_source_chats")
        ):
            source = self.available_sources.get(chat_id)
            if source is None:
                log.warning("Selected source chat %s is no longer available", chat_id)
                continue
            self.sources[chat_id] = source

    async def _toggle_source(self, source: SourceChat) -> str:
        async with self._source_lock:
            if source.chat_id in self.sources:
                if source.chat_id in self._configured_source_ids:
                    return "fixed"
                del self.sources[source.chat_id]
                self._save_selected_sources()
                return "removed"

            if len(self.sources) >= MAX_SELECTED_SOURCES:
                return "limit"
            self.sources[source.chat_id] = source
            self._save_selected_sources()
        self._schedule_backfill((source,))
        return "added"

    def _save_selected_sources(self) -> None:
        selected = sorted(
            chat_id
            for chat_id in self.sources
            if chat_id not in self._configured_source_ids
        )
        self.archive.set_state("selected_source_chats", json.dumps(selected))

    def _schedule_backfill(self, sources: Sequence[SourceChat]) -> None:
        if not sources:
            return
        task = asyncio.create_task(
            self._backfill_and_classify(sources), name="selected-source-backfill"
        )
        self._backfill_tasks.add(task)
        task.add_done_callback(self._finish_backfill_task)

    def _finish_backfill_task(self, task: asyncio.Task[None]) -> None:
        self._backfill_tasks.discard(task)
        if task.cancelled():
            return
        try:
            task.result()
        except Exception:
            log.exception("Background source backfill failed")

    async def _backfill_and_classify(self, sources: Sequence[SourceChat]) -> None:
        await self._backfill_sources(sources)
        if self._ai_enabled():
            await self._classify_sources(sources)

    def _schedule_classification(
        self, sources: Sequence[SourceChat], force: bool = False
    ) -> None:
        if not sources or not self._ai_enabled():
            return
        task = asyncio.create_task(
            self._classify_sources(sources, force=force), name="content-classification"
        )
        self._classification_tasks.add(task)
        task.add_done_callback(self._finish_classification_task)

    def _finish_classification_task(self, task: asyncio.Task[None]) -> None:
        self._classification_tasks.discard(task)
        if task.cancelled():
            return
        try:
            task.result()
        except Exception:
            log.exception("Background content classification failed")

    def _register_handlers(self) -> None:
        self.user.add_event_handler(self._on_new_message, events.NewMessage)
        self.user.add_event_handler(self._on_edited_message, events.MessageEdited)
        self.user.add_event_handler(self._on_deleted_message, events.MessageDeleted)
        self.bot.add_event_handler(self._on_help, events.NewMessage(pattern=r"^/(start|help)$"))
        self.bot.add_event_handler(self._on_status, events.NewMessage(pattern=r"^/status$"))
        self.bot.add_event_handler(self._on_retry, events.NewMessage(pattern=r"^/retry$"))
        self.bot.add_event_handler(self._on_summary, events.NewMessage(pattern=r"^/(summary|digest)$"))
        self.bot.add_event_handler(self._on_settings, events.NewMessage(pattern=r"^/settings$"))
        self.bot.add_event_handler(self._on_content, events.NewMessage(pattern=r"^/content$"))
        self.bot.add_event_handler(self._on_checkin, events.NewMessage(pattern=r"^/checkin$"))
        self.bot.add_event_handler(self._on_refresh, events.NewMessage(pattern=r"^/refresh$"))
        self.bot.add_event_handler(self._on_alerts, events.NewMessage(pattern=r"^/alerts$"))
        self.bot.add_event_handler(self._on_topics, events.NewMessage(pattern=r"^/topics$"))
        self.bot.add_event_handler(self._on_backup, events.NewMessage(pattern=r"^/backup$"))
        self.bot.add_event_handler(self._on_ask, events.NewMessage(pattern=r"^/ask(?:\s+(.+))?$"))
        self.bot.add_event_handler(self._on_groups, events.NewMessage(pattern=r"^/groups$"))
        self.bot.add_event_handler(self._on_recent, events.NewMessage(pattern=r"^/recent(?:\s+(.+))?$"))
        self.bot.add_event_handler(
            self._on_group_callback,
            events.CallbackQuery(
            pattern=rb"^(?:(?:lang|sl|g|gp|ga|gx|gd|r|rp|c|cp|cr|cra|k|kp|kc|km|kt|ke|kr|kd|kh|ko|kf|ka|kb|ks|ki|k7|kx|ku|kv|kw|tp|td|ti|af|ro)(?::|$)|(?:s|st|sd)$)"
            ),
        )
        self.bot.add_event_handler(self._on_private_text, events.NewMessage(incoming=True))

    async def _on_new_message(self, event: Any) -> None:
        source = self.sources.get(event.chat_id)
        if source is not None:
            await self._store_telegram_message(source, event.message)
        await self._observe_checkin_message(event)
        await self._suggest_checkin_from_message(event)
        await self._schedule_alert_analysis(event)

    async def _on_edited_message(self, event: Any) -> None:
        source = self.sources.get(event.chat_id)
        if source is not None:
            await self._store_telegram_message(source, event.message)

    async def _on_deleted_message(self, event: Any) -> None:
        if event.chat_id in self.sources:
            self.archive.delete(event.chat_id, event.deleted_ids)

    async def _store_telegram_message(
        self, source: SourceChat, message: Any
    ) -> MessageWriteResult:
        text = message.raw_text or ""
        if not text:
            return MessageWriteResult.SKIPPED
        sender = message.sender
        if sender is None:
            try:
                sender = await message.get_sender()
            except Exception:
                sender = None
        return self.archive.upsert(
            StoredMessage(
                chat_id=source.chat_id,
                message_id=int(message.id),
                chat_name=source.name,
                chat_username=source.username,
                sender_id=getattr(sender, "id", None),
                sender_name=_sender_name(sender),
                sent_at=message.date,
                text=text,
                reply_to_id=getattr(message, "reply_to_msg_id", None),
            )
        )

    async def _backfill(self) -> None:
        await self._backfill_sources(tuple(self.sources.values()))

    async def _backfill_sources(self, sources: Sequence[SourceChat]) -> None:
        if self.settings.backfill_days <= 0:
            return
        cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(
            days=self.settings.backfill_days
        )
        log.info("Backfill started sources=%d cutoff=%s", len(sources), cutoff.isoformat())
        for source in sources:
            scanned = inserted = updated = 0
            async for message in self.user.iter_messages(
                source.entity, limit=self.settings.backfill_max_messages
            ):
                if message.date < cutoff:
                    break
                scanned += 1
                result = await self._store_telegram_message(source, message)
                inserted += result is MessageWriteResult.INSERTED
                updated += result is MessageWriteResult.UPDATED
            log.info(
                "Backfill completed chat_id=%s scanned=%d inserted=%d updated=%d unchanged=%d",
                source.chat_id,
                scanned,
                inserted,
                updated,
                scanned - inserted - updated,
            )
        log.info("Backfill completed sources=%d", len(sources))

    async def _sync_reconciler(self) -> None:
        while True:
            await asyncio.sleep(SYNC_RECONCILE_INTERVAL_SECONDS)
            scanned = inserted = updated = 0
            now_monotonic = time.monotonic()
            active_chat_ids = set(self.sources)
            for chat_id in set(self._sync_reconcile_failures) - active_chat_ids:
                self._sync_reconcile_failures.pop(chat_id, None)
                self._sync_reconcile_retry_at.pop(chat_id, None)
            for source in tuple(self.sources.values()):
                if now_monotonic < self._sync_reconcile_retry_at.get(source.chat_id, 0.0):
                    continue
                try:
                    async for message in self.user.iter_messages(
                        source.entity, limit=SYNC_RECONCILE_MESSAGE_LIMIT
                    ):
                        scanned += 1
                        result = await self._store_telegram_message(source, message)
                        inserted += result is MessageWriteResult.INSERTED
                        updated += result is MessageWriteResult.UPDATED
                    self._sync_reconcile_failures.pop(source.chat_id, None)
                    self._sync_reconcile_retry_at.pop(source.chat_id, None)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    failures = self._sync_reconcile_failures.get(source.chat_id, 0) + 1
                    self._sync_reconcile_failures[source.chat_id] = failures
                    delay = _sync_reconcile_backoff_seconds(failures)
                    delay += random.uniform(0.0, min(60.0, delay * 0.2))
                    self._sync_reconcile_retry_at[source.chat_id] = (
                        now_monotonic + delay
                    )
                    if _is_transient_sync_error(exc):
                        log.warning(
                            "Recent-message reconciliation deferred chat_id=%s "
                            "error_type=%s retry_in=%.0fs failure_count=%d",
                            source.chat_id,
                            type(exc).__name__,
                            delay,
                            failures,
                        )
                    else:
                        log.exception(
                            "Recent-message reconciliation failed for chat id=%s "
                            "retry_in=%.0fs failure_count=%d",
                            source.chat_id,
                            delay,
                            failures,
                        )
            log.info(
                "Reconciled recent messages scanned=%d inserted=%d updated=%d unchanged=%d",
                scanned,
                inserted,
                updated,
                scanned - inserted - updated,
            )

    async def _heartbeat(self) -> None:
        while True:
            if not self.user.is_connected() or not self.bot.is_connected():
                clear_health()
                raise RuntimeError("Telegram client disconnected")
            mark_healthy()
            await asyncio.sleep(HEALTH_HEARTBEAT_INTERVAL_SECONDS)

    async def _startup_work(self) -> None:
        """Run slow archive warm-up without delaying liveness reporting."""
        await self._backfill()
        if self._ai_enabled():
            await self._classify_sources(tuple(self.sources.values()))
        else:
            self._prune_ai_retry_state(dt.datetime.now(dt.timezone.utc))
        self.archive.prune(self.settings.retention_days)
        log.info("Startup archive warm-up completed")

    def _finish_startup_task(self, task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        try:
            task.result()
        except Exception:
            log.exception("Startup archive warm-up failed")

    async def _on_help(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        if self._language() is None:
            text, buttons = self._language_picker()
            await event.reply(text, buttons=buttons)
            return
        event = self._localized_event(event)
        await event.reply(
            "可用命令：\n"
            "/groups - 分页多选要归档的已加入群组\n"
            "/recent [数量] - 选择群组并读取最近消息\n"
            "/ask <问题> - 查询已归档的群聊历史\n"
            "/summary - 立即生成过去 24 小时摘要\n"
            "/content - 识别内容类型并排除成人群摘要\n"
            "/checkin - 管理自动签到\n"
            "/alerts - 配置重大事件提醒\n"
            "/topics - 管理关键词话题订阅\n"
            "/refresh - 重新扫描群组和机器人\n"
            "/backup - 导出不含凭据的消息数据库\n"
            "/settings - 设置每日推送时间和开关\n"
            "/status - 查看归档和定时任务状态\n\n"
            "/retry - 手动重试等待中的签到识别\n\n"
            "也可以直接私聊发送问题。群组选择和最近消息仅在私聊中可用。"
        )

    def _language(self) -> str | None:
        getter = getattr(getattr(self, "archive", None), "get_state", None)
        value = getter(LANGUAGE_STATE) if getter is not None else None
        return value if value in {"zh", "en"} else None

    def _set_language(self, language: str) -> None:
        if language not in {"zh", "en"}:
            raise ValueError("unsupported language")
        self.archive.set_state(LANGUAGE_STATE, language)
        # The LLM instance is shared by all handlers; this keeps generated
        # summaries and alerts aligned with the selected Bot language.
        if hasattr(self.llm, "output_language"):
            self.llm.output_language = language

    def _language_picker(self) -> tuple[str, list[list[Any]]]:
        return (
            "请选择语言 / Choose a language",
            [
                [Button.inline("中文", data=b"lang:zh"), Button.inline("English", data=b"lang:en")]
            ],
        )

    def _text(self, text: str) -> str:
        return _localize_text(text, self._language())

    def _localized_event(self, event: Any) -> Any:
        language = self._language()
        return _LocalizedEvent(event, language) if language else event

    def _button(self, label: str, data: bytes) -> Any:
        return Button.inline(self._text(label), data=data)

    async def _reply(self, event: Any, text: str, **kwargs: Any) -> Any:
        if "buttons" not in kwargs:
            return await event.reply(self._text(text), **kwargs)
        return await event.reply(self._text(text), buttons=self._localize_buttons(kwargs["buttons"]), **{k: v for k, v in kwargs.items() if k != "buttons"})

    async def _edit(self, event: Any, text: str, **kwargs: Any) -> Any:
        if "buttons" not in kwargs:
            return await event.edit(self._text(text), **kwargs)
        return await event.edit(self._text(text), buttons=self._localize_buttons(kwargs["buttons"]), **{k: v for k, v in kwargs.items() if k != "buttons"})

    async def _answer(self, event: Any, text: str = "", **kwargs: Any) -> Any:
        return await event.answer(self._text(text), **kwargs)

    def _localize_buttons(self, buttons: Any) -> Any:
        if not buttons:
            return buttons
        return [
            [
                Button.inline(
                    _localize_text(getattr(button, "text", ""), self._language()),
                    data=getattr(button, "data", b""),
                )
                for button in row
            ]
            for row in buttons
        ]

    async def _send_bot_message(self, target: int | str, text: str, **kwargs: Any) -> Any:
        if getattr(self, "_require_language", False) and self._language() is None:
            log.info("Skipping proactive Bot message until a language is selected")
            return None
        if "buttons" in kwargs:
            kwargs["buttons"] = self._localize_buttons(kwargs["buttons"])
        return await self.bot.send_message(target, self._text(text), **kwargs)

    async def _send_bot_file(self, target: int | str, path: Any, **kwargs: Any) -> Any:
        if getattr(self, "_require_language", False) and self._language() is None:
            log.info("Skipping proactive Bot file until a language is selected")
            return None
        if isinstance(kwargs.get("caption"), str):
            kwargs["caption"] = self._text(kwargs["caption"])
        return await self.bot.send_file(target, path, **kwargs)

    async def _on_status(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        count = self.archive.count(tuple(self.sources))
        overrides, classifications = self._content_state()
        adult_count = sum(
            _summary_excluded(source.chat_id, overrides, classifications)
            for source in self.sources.values()
        )

        hour, minute = self._digest_schedule()
        checkins = self._checkin_configs()
        enabled_checkins = sum(config.enabled for config in checkins.values())
        today = dt.datetime.now(ZoneInfo(self.settings.timezone))
        checkin_counts = _checkin_today_counts(checkins, today.date().isoformat())
        next_checkin = self._next_checkin_status(today)
        alert_enabled, _ = self._alert_config()
        schedule = f"{hour:02d}:{minute:02d}"
        names = (
            "\n".join(f"- {source.name}" for source in self.sources.values())
            or "- 暂未选择"
        )
        model_order = getattr(self.settings, "llm_models", ())
        if not model_order:
            model_order = tuple(
                item.strip()
                for item in (
                    f"{self.settings.llm_model},{self.settings.llm_fallback_model or ''}"
                ).split(",")
                if item.strip()
            )
        text = (
            f"已归档消息：{count}\n来源群组（{len(self.sources)}）：\n{names}\n"
            f"可选择群组：{len(self.available_sources)}\n"
            f"后台回填任务：{len(self._backfill_tasks)} 个\n"
            f"摘要排除的成人群：{adult_count} 个\n"
            f"每日推送：{'开启' if self._digest_enabled() else '已关闭'}\n"
            f"每日摘要：{schedule}（{self.settings.timezone}）\n"
            f"自动签到：{enabled_checkins}/{len(checkins)} 个群已开启\n"
            f"今日签到：成功 {checkin_counts['verified']}，未验证 {checkin_counts['sent_unverified']}，"
            f"失败 {checkin_counts['failed'] + checkin_counts['send_failed']}，待执行 {checkin_counts['pending']}\n"
            f"下次签到：{next_checkin}\n"
            f"重大事件提醒：{'开启' if alert_enabled else '关闭'}\n"
            f"话题订阅：{len(self._topic_subscriptions())} 个\n"
            f"AI 功能：{'开启' if self._ai_enabled() else '已关闭'}\n"
            + (f"AI 模型顺序：{' → '.join(model_order)}" if self._ai_enabled() else "AI 模型调用已停用")
        )
        await _send_long(event, text)

    async def _on_retry(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        if not self._ai_enabled():
            await event.reply("AI 功能已关闭，未触发 AI 重试。")
            return
        checkin_status, checkin_count = await self._retry_deferred_checkin_suggestions(
            dt.datetime.now(ZoneInfo(self.settings.timezone)), force=True
        )
        ai_status, ai_count = await self._retry_ai_jobs(
            dt.datetime.now(ZoneInfo(self.settings.timezone)), force=True
        )
        status = ai_status if ai_status is not None else checkin_status
        count = checkin_count + ai_count
        if status is True:
            await event.reply(f"已手动触发 {count} 个待处理 AI 任务的重试。")
        elif status is False:
            await event.reply("当前配置的 AI 模型仍不可用，暂不重试；候选已保留。")
        else:
            await event.reply("暂时无法确认 AI 状态，未触发重试；候选已保留。")

    async def _on_summary(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        if not self._ai_enabled():
            await event.reply("AI 功能已关闭，暂不生成摘要。")
            return
        if not self.sources:
            await event.reply("暂无选择的归档群，使用 /groups 添加。")
            return
        await event.reply("正在生成过去 24 小时摘要...")
        await self._send_digest(event.chat_id)

    async def _on_settings(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        self._pending_schedule_users.discard(event.sender_id)
        text, buttons = self._settings_picker()
        await event.reply(text, buttons=buttons)

    async def _on_content(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        if not self._ai_enabled():
            await event.reply("AI 功能已关闭，暂不进行内容分类。")
            return
        await self._send_group_picker(event, mode="content", page=0)

    async def _on_checkin(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        self._pending_checkin_text_users.pop(event.sender_id, None)
        self._pending_checkin_schedule_users.pop(event.sender_id, None)
        text, buttons = self._checkin_picker()
        await event.reply(text, buttons=buttons)

    async def _on_refresh(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        await event.reply("正在重新扫描 Telegram 对话列表...")
        count = await self._refresh_dialogs()
        await event.reply(f"扫描完成：发现 {count} 个可签到群组或机器人。")

    async def _on_alerts(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        text, buttons = self._alerts_picker()
        await event.reply(text, buttons=buttons)

    async def _on_topics(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        text, buttons = self._topics_picker()
        await event.reply(text, buttons=buttons)

    async def _on_backup(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        await event.reply("正在生成一致性数据库备份，请稍候...")
        try:
            path = await asyncio.to_thread(self._create_backup)
            await self._send_bot_file(
                event.chat_id,
                path,
                caption="消息数据库备份。此文件不包含 .env、Telegram 会话或 API 密钥。",
            )
            self._prune_backups()
        except Exception:
            log.exception("Database backup failed")
            await event.reply("备份失败，请检查服务日志。")

    def _settings_picker(self) -> tuple[str, list[list[Any]]]:
        hour, minute = self._digest_schedule()
        enabled = self._digest_enabled()
        text = (
            "每日摘要设置\n"
            f"时间：{hour:02d}:{minute:02d}（UTC+8）\n"
            f"推送：{'开启' if enabled else '已关闭'}\n"
            "推送对象：仅当前配置的本人私聊"
        )
        buttons = [
            [Button.inline("更改推送时间", data=b"st")],
            [Button.inline("关闭每日推送" if enabled else "开启每日推送", data=b"sd")],
            [Button.inline("更改语言", data=b"sl")],
        ]
        return text, buttons

    def _alerts_picker(self) -> tuple[str, list[list[Any]]]:
        enabled, keywords = self._alert_config()
        text = (
            "重大事件提醒\n"
            f"状态：{'开启' if enabled else '关闭'}\n"
            f"关键词：{', '.join(keywords)}\n"
            "仅明确风险、影响或硬截止会进入 AI 复核；疑问、传闻、例行通知和讨论不会推送。"
        )
        return text, [
            [Button.inline("关闭提醒" if enabled else "开启提醒", data=b"ka")],
            [Button.inline("修改关键词", data=b"kb")],
        ]

    def _topic_subscriptions(self) -> list[dict[str, Any]]:
        archive = getattr(self, "archive", None)
        if archive is None or not hasattr(archive, "get_state"):
            return []
        try:
            raw = json.loads(archive.get_state(TOPIC_SUBSCRIPTIONS_STATE) or "[]")
        except json.JSONDecodeError:
            return []
        if not isinstance(raw, list):
            return []
        result: list[dict[str, Any]] = []
        for item in raw[:MAX_TOPIC_SUBSCRIPTIONS]:
            if not isinstance(item, dict):
                continue
            try:
                chat_id = int(item["chat_id"])
            except (KeyError, TypeError, ValueError):
                continue
            keyword = " ".join(str(item.get("keyword", "")).split())[:80]
            if keyword:
                result.append({"chat_id": chat_id, "keyword": keyword, "last_sent": str(item.get("last_sent", ""))})
        return result

    def _save_topic_subscriptions(self, values: Sequence[dict[str, Any]]) -> None:
        self.archive.set_state(TOPIC_SUBSCRIPTIONS_STATE, json.dumps(list(values)[:MAX_TOPIC_SUBSCRIPTIONS], ensure_ascii=False))

    def _topics_picker(self) -> tuple[str, list[list[Any]]]:
        subscriptions = self._topic_subscriptions()
        lines = ["话题订阅", "命中关键词后由 AI 判断是否为新进展，并私聊提醒。"]
        buttons: list[list[Any]] = [[Button.inline("添加订阅", data=b"tp:0")]]
        for index, item in enumerate(subscriptions):
            source = self.available_sources.get(int(item["chat_id"]))
            name = source.name if source else str(item["chat_id"])
            lines.append(f"- {name}：{item['keyword']}")
            buttons.append([Button.inline("移除：" + _short_name(f"{name} {item['keyword']}", 28), data=f"td:{index}".encode())])
        if len(subscriptions) >= MAX_TOPIC_SUBSCRIPTIONS:
            lines.append(f"已达到 {MAX_TOPIC_SUBSCRIPTIONS} 个订阅上限。")
        return "\n".join(lines), buttons

    def _topic_target_picker(self, page: int) -> tuple[str, list[list[Any]]]:
        groups = sorted(self.available_sources.values(), key=lambda source: source.name.casefold())
        pages = max(1, (len(groups) + GROUPS_PAGE_SIZE - 1) // GROUPS_PAGE_SIZE)
        page = max(0, min(page, pages - 1))
        current = groups[page * GROUPS_PAGE_SIZE : (page + 1) * GROUPS_PAGE_SIZE]
        buttons = [[Button.inline(_short_name(source.name, 34), data=f"ti:{page}:{source.chat_id}".encode())] for source in current]
        navigation: list[Any] = []
        if page > 0:
            navigation.append(Button.inline("上一页", data=f"tp:{page - 1}".encode()))
        if page + 1 < pages:
            navigation.append(Button.inline("下一页", data=f"tp:{page + 1}".encode()))
        if navigation:
            buttons.append(navigation)
        buttons.append([Button.inline("返回订阅", data=b"tp:back")])
        return f"选择要订阅的群组（第 {page + 1}/{pages} 页）：", buttons

    def _checkin_picker(self) -> tuple[str, list[list[Any]]]:
        configs = self._checkin_configs()
        if not configs:
            text = (
                "自动签到\n"
                "尚未配置签到目标。签到会使用你的 Telegram 个人账号，按设定时间发送文本。"
            )
        else:
            lines = ["自动签到"]
            for chat_id, config in sorted(configs.items(), key=lambda item: self._checkin_name(item[0])):
                state = "开启" if config.enabled else "关闭"
                last = config.last_success_day or "尚未签到"
                lines.append(
                    f"- {self._checkin_label(chat_id)}：{state}，"
                    f"{config.hour:02d}:{config.minute:02d}+随机偏移，上次 {last}"
                    + (f"，连续失败 {config.failure_streak} 天" if config.failure_streak else "")
                    + (f"，连续未验证 {config.unverified_streak} 天" if config.unverified_streak else "")
                )
            text = "\n".join(lines)
        buttons: list[list[Any]] = [
            [Button.inline("添加签到目标", data=b"kp:0")],
            [Button.inline("刷新群组和机器人", data=b"kf")],
        ]
        for chat_id in sorted(configs):
            buttons.append(
                [
                    Button.inline(
                        "配置：" + _short_name(self._checkin_label(chat_id), 30),
                        data=f"kc:{chat_id}".encode(),
                    )
                ]
            )
        return text, buttons

    def _checkin_name(self, chat_id: int) -> str:
        target = self.available_checkin_targets.get(chat_id)
        return target.name if target is not None else f"不可用目标 ({chat_id})"

    def _checkin_label(self, chat_id: int) -> str:
        target = self.available_checkin_targets.get(chat_id)
        if target is None:
            return self._checkin_name(chat_id)
        prefix = "机器人" if target.target_kind == "bot" else "群组"
        return f"{prefix}：{target.name}"

    def _checkin_target_picker(self, page: int) -> tuple[str, list[list[Any]] | None]:
        targets = sorted(
            self.available_checkin_targets.values(),
            key=lambda target: (target.target_kind, target.name.casefold()),
        )
        if not targets:
            return "未发现可选择的群组或机器人。", None
        pages = max(1, (len(targets) + GROUPS_PAGE_SIZE - 1) // GROUPS_PAGE_SIZE)
        page = max(0, min(page, pages - 1))
        configs = self._checkin_configs()
        buttons: list[list[Any]] = []
        for target in targets[page * GROUPS_PAGE_SIZE : (page + 1) * GROUPS_PAGE_SIZE]:
            action = "配置" if target.chat_id in configs else "添加"
            buttons.append(
                [
                    Button.inline(
                        f"{action}：" + _short_name(self._checkin_label(target.chat_id), 34),
                        data=f"k:{page}:{target.chat_id}".encode(),
                    )
                ]
            )
        navigation: list[Any] = []
        if page:
            navigation.append(Button.inline("上一页", data=f"kp:{page - 1}".encode()))
        if page + 1 < pages:
            navigation.append(Button.inline("下一页", data=f"kp:{page + 1}".encode()))
        if navigation:
            buttons.append(navigation)
        return f"选择自动签到目标（群组或机器人，第 {page + 1}/{pages} 页）：", buttons

    def _checkin_config_picker(self, chat_id: int) -> tuple[str, list[list[Any]]]:
        config = self._checkin_configs().get(chat_id)
        if config is None:
            return "该签到目标不存在。", [[Button.inline("返回", data=b"kc:0")]]
        state = "开启" if config.enabled else "关闭"
        last = config.last_success_day or "尚未签到"
        topic = str(config.topic_id) if config.topic_id else "主聊天"
        text = (
            f"自动签到：{self._checkin_label(chat_id)}\n"
            f"状态：{state}\n"
            f"时间：{config.hour:02d}:{config.minute:02d}（UTC+8，随机延后 300-800ms）\n"
            f"Topic：{topic}\n"
            f"文本：{config.text}\n"
            f"上次状态：{config.last_status or '尚未执行'}，{last}\n"
            f"详情：{config.last_detail or '无'}\n"
            + (f"连续未验证：{config.unverified_streak} 天\n" if config.unverified_streak else "")
            + "立即签到会计入今天，避免定时任务重复发送。"
        )
        return text, [
            [Button.inline("更改签到文本", data=f"km:{chat_id}".encode())],
            [Button.inline("更改签到时间", data=f"kt:{chat_id}".encode())],
            [Button.inline("设置 Topic", data=f"ko:{chat_id}".encode())],
            [
                Button.inline(
                    "关闭自动签到" if config.enabled else "开启自动签到",
                    data=f"ke:{chat_id}".encode(),
                )
            ],
            [Button.inline("立即签到", data=f"kr:{chat_id}".encode())],
            [Button.inline("移除此群", data=f"kd:{chat_id}".encode())],
            [Button.inline("查看签到记录", data=f"kh:{chat_id}".encode())],
            [Button.inline("返回列表", data=b"kc:0")],
        ]

    def _checkin_history_picker(self, chat_id: int) -> tuple[str, list[list[Any]]]:
        config = self._checkin_configs().get(chat_id)
        if config is None:
            return "该签到目标不存在。", [[Button.inline("返回", data=b"kc:0")]]
        lines = [f"签到记录：{self._checkin_label(chat_id)}"]
        if not config.history:
            lines.append("暂无记录。")
        else:
            for record in reversed(config.history[-14:]):
                detail = f"：{record.detail}" if record.detail else ""
                lines.append(f"{record.day} {record.status}{detail}")
        return "\n".join(lines), [[Button.inline("返回配置", data=f"kc:{chat_id}".encode())]]

    async def _on_ask(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        if not self._ai_enabled():
            await event.reply("AI 功能已关闭，暂不支持历史问答。")
            return
        match = event.pattern_match
        question = match.group(1).strip() if match and match.group(1) else ""
        if not question:
            await event.reply("用法：/ask <问题>")
            return
        await self._answer_question(event, question)

    async def _on_groups(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        await self._send_group_picker(event, mode="groups", page=0)

    async def _on_recent(self, event: Any) -> None:
        if not await self._private_authorized(event):
            return
        event = self._localized_event(event)
        raw_count = event.pattern_match.group(1) if event.pattern_match else None
        count = _recent_count(raw_count)
        if count is None:
            await event.reply(f"用法：/recent [1-{MAX_RECENT_MESSAGES}]")
            return
        await self._send_group_picker(event, mode="recent", page=0, count=count)

    async def _send_group_picker(
        self, event: Any, mode: str, page: int, count: int = DEFAULT_RECENT_MESSAGES
    ) -> None:
        text, buttons = self._group_picker(mode, page, count)
        await event.reply(text, buttons=buttons)

    def _group_picker(
        self, mode: str, page: int, count: int
    ) -> tuple[str, list[list[Any]] | None]:
        candidates = self.sources.values() if mode == "content" else self.available_sources.values()
        groups = sorted(candidates, key=lambda source: source.name.casefold())
        if not groups:
            return (
                "暂无可管理的归档群。请先使用 /groups 选择要归档的群组。"
                if mode == "content"
                else "未发现可选择的群组。确认已授权的 Telegram 账号已加入目标群，然后稍后重启服务。",
                None,
            )

        pages = max(1, (len(groups) + GROUPS_PAGE_SIZE - 1) // GROUPS_PAGE_SIZE)
        page = max(0, min(page, pages - 1))
        start = page * GROUPS_PAGE_SIZE
        buttons: list[list[Any]] = []
        overrides, classifications = self._content_state()
        for source in groups[start : start + GROUPS_PAGE_SIZE]:
            if mode == "groups":
                selected = source.chat_id in self.sources
                label = ("取消归档：" if selected else "归档：") + _short_name(source.name)
                data = f"g:{page}:{source.chat_id}".encode()
            elif mode == "recent":
                label = "读取：" + _short_name(source.name)
                data = f"r:{count}:{page}:{source.chat_id}".encode()
            else:
                status = _content_status(source.chat_id, overrides, classifications)
                label = f"{CONTENT_STATUS_LABELS[status]}：" + _short_name(source.name, 32)
                data = f"c:{page}:{source.chat_id}".encode()
            buttons.append([Button.inline(label, data=data)])

        navigation: list[Any] = []
        if page:
            prefix = {"groups": "gp", "recent": "rp", "content": "cp"}[mode]
            data = (
                f"{prefix}:{page - 1}"
                if mode != "recent"
                else f"{prefix}:{count}:{page - 1}"
            )
            navigation.append(Button.inline("上一页", data=data.encode()))
        if page + 1 < pages:
            prefix = {"groups": "gp", "recent": "rp", "content": "cp"}[mode]
            data = (
                f"{prefix}:{page + 1}"
                if mode != "recent"
                else f"{prefix}:{count}:{page + 1}"
            )
            navigation.append(Button.inline("下一页", data=data.encode()))
        if navigation:
            buttons.append(navigation)

        if mode == "groups":
            buttons.append(
                [
                    Button.inline("全选本页", data=f"ga:{page}".encode()),
                    Button.inline("清除本页", data=f"gx:{page}".encode()),
                ]
            )
            buttons.append([Button.inline("完成", data=f"gd:{page}".encode())])
            text = f"选择归档群组（已选 {len(self.sources)} 个，第 {page + 1}/{pages} 页）："
        elif mode == "recent":
            text = f"选择要读取最近 {count} 条消息的群组（第 {page + 1}/{pages} 页）："
        else:
            text = (
                f"内容分类（成人群不参与摘要，第 {page + 1}/{pages} 页）：\n"
                "点击群组可切换“排除成人摘要”与“参与摘要”；自动识别仅依据近期文字。"
            )
            buttons.append(
                [
                    Button.inline("重新分析本页", data=f"cr:{page}".encode()),
                    Button.inline("重新分析所有群", data=b"cra"),
                ]
            )
        return text, buttons

    async def _set_group_page(self, page: int, selected: bool) -> tuple[int, int, bool]:
        groups = sorted(
            self.available_sources.values(), key=lambda source: source.name.casefold()
        )
        pages = max(1, (len(groups) + GROUPS_PAGE_SIZE - 1) // GROUPS_PAGE_SIZE)
        page = max(0, min(page, pages - 1))
        page_groups = groups[page * GROUPS_PAGE_SIZE : (page + 1) * GROUPS_PAGE_SIZE]
        added: list[SourceChat] = []
        removed: list[int] = []
        limited = False
        async with self._source_lock:
            sources = dict(self.sources)
            if selected:
                for source in page_groups:
                    if source.chat_id in sources or source.chat_id in self._configured_source_ids:
                        continue
                    if len(sources) >= MAX_SELECTED_SOURCES:
                        limited = True
                        break
                    sources[source.chat_id] = source
                    added.append(source)
            else:
                for source in page_groups:
                    if source.chat_id in self._configured_source_ids:
                        continue
                    if source.chat_id in sources:
                        del sources[source.chat_id]
                        removed.append(source.chat_id)
            self.sources = {chat_id: sources[chat_id] for chat_id in sorted(sources)}
            self._save_selected_sources()
        self._schedule_backfill(added)
        return len(added), len(removed), limited

    async def _on_group_callback(self, event: Any) -> None:
        if event.sender_id not in self.settings.allowed_user_ids:
            await event.answer("无权访问。", alert=True)
            return
        if not getattr(event, "is_private", False):
            await event.answer("请私聊机器人使用。", alert=True)
            return

        try:
            parts = event.data.decode().split(":")
            action = parts[0]
            if action == "lang" and len(parts) == 2:
                self._set_language(parts[1])
                await event.answer()
                await event.edit(
                    "语言已切换为中文。"
                    if parts[1] == "zh"
                    else "Language switched to English."
                )
                await self._set_bot_commands()
                return
            event = self._localized_event(event)
            if action == "sl" and len(parts) == 1:
                text, buttons = self._language_picker()
                await event.edit(text, buttons=buttons)
                return
            if action == "s" and len(parts) == 1:
                text, buttons = self._settings_picker()
                await event.edit(text, buttons=buttons)
                return
            if action == "st" and len(parts) == 1:
                self._pending_schedule_users.add(event.sender_id)
                await event.answer()
                await event.edit(
                    "请直接发送推送时间，格式为 HH:MM，例如 21:30。\n"
                    "时区固定为 UTC+8。"
                )
                return
            if action == "sd" and len(parts) == 1:
                enabled = not self._digest_enabled()
                self.archive.set_state("digest_enabled", "1" if enabled else "0")
                await event.answer("每日推送已开启。" if enabled else "每日推送已关闭。")
                text, buttons = self._settings_picker()
                await event.edit(text, buttons=buttons)
                return
            if action == "kf" and len(parts) == 1:
                await event.answer("正在重新扫描 Telegram 对话...")
                count = await self._refresh_dialogs()
                await event.edit(f"扫描完成：发现 {count} 个可签到群组或机器人。", buttons=[[Button.inline("打开签到", data=b"kc:0")]])
                return
            if action == "ka" and len(parts) == 1:
                enabled, keywords = self._alert_config()
                self.archive.set_state(
                    CHECKIN_ALERT_STATE,
                    json.dumps({"enabled": not enabled, "keywords": list(keywords)}, ensure_ascii=False),
                )
                await event.answer("重大事件提醒已开启。" if not enabled else "重大事件提醒已关闭。")
                text, buttons = self._alerts_picker()
                await event.edit(text, buttons=buttons)
                return
            if action == "kb" and len(parts) == 1:
                self._pending_alert_keywords_users.add(event.sender_id)
                await event.answer()
                await event.edit("请发送逗号分隔的关键词，例如：紧急,故障,截止,涨价")
                return
            if action == "tp" and len(parts) == 2:
                if parts[1] == "back":
                    text, buttons = self._topics_picker()
                    await event.edit(text, buttons=buttons)
                    return
                if len(self._topic_subscriptions()) >= MAX_TOPIC_SUBSCRIPTIONS:
                    await event.answer("已达到订阅上限。", alert=True)
                    return
                text, buttons = self._topic_target_picker(int(parts[1]))
                await event.answer()
                await event.edit(text, buttons=buttons)
                return
            if action == "ti" and len(parts) == 3:
                chat_id = int(parts[2])
                if chat_id not in self.available_sources:
                    raise ValueError("unknown topic target")
                self._pending_topic_users[event.sender_id] = chat_id
                await event.answer()
                await event.edit("请发送要关注的关键词，例如：固件发布、漏洞、价格变化")
                return
            if action == "td" and len(parts) == 2:
                index = int(parts[1])
                subscriptions = self._topic_subscriptions()
                if not 0 <= index < len(subscriptions):
                    raise ValueError("unknown topic subscription")
                subscriptions.pop(index)
                self._save_topic_subscriptions(subscriptions)
                await event.answer("订阅已移除。")
                text, buttons = self._topics_picker()
                await event.edit(text, buttons=buttons)
                return
            if action == "af" and len(parts) == 3:
                feedback, encoded = parts[1], parts[2]
                chat_id, topic = _decode_alert_feedback(encoded)
                self._save_alert_feedback(chat_id, topic, feedback)
                await event.answer("反馈已保存。")
                await event.edit("已记录你的反馈，后续会减少相同主题的重复提醒。")
                return
            if action in {"ks", "ki", "k7", "kx"} and len(parts) == 2:
                chat_id = int(parts[1])
                source = self.available_sources.get(chat_id)
                if source is None:
                    raise ValueError("unknown suggestion target")
                self._checkin_suggestion_days = {
                    item for item in self._checkin_suggestion_days if item[0] != chat_id
                }
                if action in {"ki", "k7", "kx"}:
                    until = {
                        "ki": dt.datetime.now(ZoneInfo(self.settings.timezone)).date(),
                        "k7": dt.datetime.now(ZoneInfo(self.settings.timezone)).date()
                        + dt.timedelta(days=6),
                    }.get(action)
                    self._set_checkin_suggestion_ignore(chat_id, until=until, permanent=action == "kx")
                    label = {"ki": "今天", "k7": "未来 7 天", "kx": "永久"}[action]
                    await event.answer(f"已忽略：{label}不再提示。")
                    await event.edit(f"已忽略“{source.name}”的签到建议：{label}不再提示。")
                    return
                configs = self._checkin_configs()
                config = configs.get(chat_id, CheckinConfig())
                suggestion = _checkin_suggestion_text(
                    self.archive.get_state(CHECKIN_SUGGESTION_STATE), chat_id
                )
                if suggestion:
                    config = _replace_checkin(config, text=suggestion)
                configs[chat_id] = config
                self._save_checkin_configs(configs)
                await event.answer("已同意，自动签到已部署。")
                await event.edit(
                    f"已为“{source.name}”部署自动签到：每天 {config.hour:02d}:{config.minute:02d}，"
                    f"随机延后 {CHECKIN_OFFSET_MIN_MS}-{CHECKIN_OFFSET_MAX_MS}ms。\n"
                    f"文本：{config.text}"
                )
                return
            if action == "kp" and len(parts) == 2:
                text, buttons = self._checkin_target_picker(int(parts[1]))
                await event.edit(text, buttons=buttons)
                return
            if action == "kc" and len(parts) == 2:
                chat_id = int(parts[1])
                if chat_id == 0:
                    text, buttons = self._checkin_picker()
                else:
                    text, buttons = self._checkin_config_picker(chat_id)
                await event.edit(text, buttons=buttons)
                return
            if action == "kh" and len(parts) == 2:
                chat_id = int(parts[1])
                await event.answer()
                text, buttons = self._checkin_history_picker(chat_id)
                await event.edit(text, buttons=buttons)
                return
            if action == "ko" and len(parts) == 2:
                chat_id = int(parts[1])
                if chat_id not in self._checkin_configs():
                    raise ValueError("unknown check-in target")
                self._pending_checkin_topic_users[event.sender_id] = chat_id
                await event.answer()
                await event.edit("请发送 Topic 根消息 ID；发送 0 表示群组主聊天。机器人目标请发送 0。")
                return
            if action == "k" and len(parts) == 3:
                page, chat_id = int(parts[1]), int(parts[2])
                if chat_id not in self.available_checkin_targets:
                    raise ValueError("unknown check-in target")
                await self._ensure_checkin(chat_id)
                text, buttons = self._checkin_config_picker(chat_id)
                await event.answer("签到目标已添加。")
                await event.edit(text, buttons=buttons)
                return
            if action == "km" and len(parts) == 2:
                chat_id = int(parts[1])
                if chat_id not in self._checkin_configs():
                    raise ValueError("unknown check-in target")
                self._pending_checkin_schedule_users.pop(event.sender_id, None)
                self._pending_checkin_text_users[event.sender_id] = chat_id
                await event.answer()
                await event.edit(
                    "请直接发送每天要向该目标发送的签到文本。\n"
                    "可包含 @机器人 和命令；仅支持文字，最多 1000 个字符。"
                )
                return
            if action == "kt" and len(parts) == 2:
                chat_id = int(parts[1])
                if chat_id not in self._checkin_configs():
                    raise ValueError("unknown check-in target")
                self._pending_checkin_text_users.pop(event.sender_id, None)
                self._pending_checkin_schedule_users[event.sender_id] = chat_id
                await event.answer()
                await event.edit("请直接发送签到时间，格式为 HH:MM，例如 08:30。\n时区固定为 UTC+8。")
                return
            if action == "ke" and len(parts) == 2:
                chat_id = int(parts[1])
                configs = self._checkin_configs()
                config = configs.get(chat_id)
                if config is None:
                    raise ValueError("unknown check-in target")
                configs[chat_id] = _replace_checkin(config, enabled=not config.enabled)
                self._save_checkin_configs(configs)
                await event.answer("自动签到已开启。" if not config.enabled else "自动签到已关闭。")
                text, buttons = self._checkin_config_picker(chat_id)
                await event.edit(text, buttons=buttons)
                return
            if action == "kr" and len(parts) == 2:
                chat_id = int(parts[1])
                if chat_id not in self._checkin_configs():
                    raise ValueError("unknown check-in target")
                await event.answer("正在发送签到...")
                try:
                    await self._send_checkin(chat_id, mark_today=True)
                except Exception:
                    log.exception("Manual check-in failed for chat id=%s", chat_id)
                    await event.edit("立即签到失败，请稍后重试。")
                    return
                text, buttons = self._checkin_config_picker(chat_id)
                await event.edit("立即签到已发送。\n\n" + text, buttons=buttons)
                return
            if action == "kd" and len(parts) == 2:
                chat_id = int(parts[1])
                configs = self._checkin_configs()
                if chat_id not in configs:
                    raise ValueError("unknown check-in target")
                del configs[chat_id]
                self._save_checkin_configs(configs)
                await event.answer("签到目标已移除。")
                text, buttons = self._checkin_picker()
                await event.edit(text, buttons=buttons)
                return
            if action in {"ku", "kv", "kw"} and len(parts) == 2:
                chat_id = int(parts[1])
                configs = self._checkin_configs()
                config = configs.get(chat_id)
                if config is None:
                    raise ValueError("unknown check-in target")
                if action == "kw":
                    del configs[chat_id]
                    message = "签到目标已移除。"
                else:
                    configs[chat_id] = _replace_checkin(
                        config,
                        enabled=config.enabled if action == "ku" else False,
                        unverified_streak=0,
                    )
                    message = (
                        "继续保留自动签到，已清除未验证计数。"
                        if action == "ku"
                        else "已关闭该目标的自动签到。"
                    )
                self._save_checkin_configs(configs)
                await event.answer(message)
                text, buttons = (
                    self._checkin_picker()
                    if action == "kw"
                    else self._checkin_config_picker(chat_id)
                )
                await event.edit(text, buttons=buttons)
                return
            if action == "gp" and len(parts) == 2:
                await self._edit_group_picker(event, "groups", int(parts[1]))
                return
            if action == "rp" and len(parts) == 3:
                await self._edit_group_picker(event, "recent", int(parts[2]), int(parts[1]))
                return
            if action == "cp" and len(parts) == 2:
                await self._edit_group_picker(event, "content", int(parts[1]))
                return
            if action == "cr" and len(parts) == 2:
                page = int(parts[1])
                self._schedule_classification(self._content_page_sources(page), force=True)
                await event.answer("正在重新分析本页群组。")
                await event.edit("本页群组正在后台重新分析。稍后发送 /content 查看结果。")
                return
            if action == "cra" and len(parts) == 1:
                count = len(self.sources)
                self._schedule_classification(tuple(self.sources.values()), force=True)
                await event.answer(f"正在重新分析全部 {count} 个归档群。")
                await event.edit("所有归档群正在后台重新分析。稍后发送 /content 查看结果。")
                return
            if action in {"ga", "gx"} and len(parts) == 2:
                added, removed, limited = await self._set_group_page(
                    int(parts[1]), selected=action == "ga"
                )
                if limited:
                    message = f"已加入 {added} 个；已达到最多 {MAX_SELECTED_SOURCES} 个群组的上限。"
                elif action == "ga":
                    message = f"本页已加入 {added} 个群组。"
                else:
                    message = f"本页已清除 {removed} 个群组。"
                await event.answer(message)
                await self._edit_group_picker(event, "groups", int(parts[1]))
                return
            if action == "gd" and len(parts) == 2:
                await event.answer("选择已保存，后台回填会继续进行。")
                await event.edit(
                    f"已保存 {len(self.sources)} 个归档群组。\n"
                    "可继续使用 /groups 修改选择。"
                )
                return
            if action == "g" and len(parts) == 3:
                page, chat_id = int(parts[1]), int(parts[2])
                source = self.available_sources.get(chat_id)
                if source is None:
                    raise ValueError("unknown source")
                result = await self._toggle_source(source)
                messages = {
                    "added": "已加入归档，后台开始回填。",
                    "removed": "已取消归档。",
                    "fixed": "此群由配置固定，不能在机器人中移除。",
                    "limit": f"最多可选择 {MAX_SELECTED_SOURCES} 个群组。",
                }
                await event.answer(messages[result])
                await self._edit_group_picker(event, "groups", page)
                return
            if action == "r" and len(parts) == 4:
                count, page, chat_id = (int(parts[1]), int(parts[2]), int(parts[3]))
                source = self.available_sources.get(chat_id)
                if source is None or not 1 <= count <= MAX_RECENT_MESSAGES:
                    raise ValueError("invalid source request")
                await event.answer()
                await event.edit(f"正在读取 {source.name} 的最近消息...")
                text = await self._recent_messages(source, count)
                await _send_long(self.bot, self._text(text), target=event.chat_id)
                await event.edit("最近消息已发送，可继续用 /recent 选择其他群组。")
                return
            if action == "c" and len(parts) == 3:
                page, chat_id = int(parts[1]), int(parts[2])
                source = self.sources.get(chat_id)
                if source is None:
                    raise ValueError("unknown source")
                overrides, classifications = self._content_state()
                excluded = _summary_excluded(chat_id, overrides, classifications)
                await self._set_content_override(chat_id, "include" if excluded else "adult")
                await event.answer("该群将参与摘要。" if excluded else "已标记成人内容，摘要将排除该群。")
                await self._edit_group_picker(event, "content", page)
                return
        except (UnicodeDecodeError, ValueError, IndexError):
            await event.answer("操作无效，请重新发送命令。", alert=True)
            return
        except Exception:
            log.exception("Group picker action failed")
            await event.answer("操作失败，请检查服务日志。", alert=True)

    async def _edit_group_picker(
        self, event: Any, mode: str, page: int, count: int = DEFAULT_RECENT_MESSAGES
    ) -> None:
        text, buttons = self._group_picker(mode, page, count)
        await event.edit(text, buttons=buttons)

    def _content_page_sources(self, page: int) -> tuple[SourceChat, ...]:
        groups = sorted(self.sources.values(), key=lambda source: source.name.casefold())
        if not groups:
            return ()
        pages = max(1, (len(groups) + GROUPS_PAGE_SIZE - 1) // GROUPS_PAGE_SIZE)
        page = max(0, min(page, pages - 1))
        return tuple(groups[page * GROUPS_PAGE_SIZE : (page + 1) * GROUPS_PAGE_SIZE])

    async def _recent_messages(self, source: SourceChat, count: int) -> str:
        records: list[tuple[dt.datetime, str, str]] = []
        async for message in self.user.iter_messages(source.entity, limit=count):
            text = (message.raw_text or "").strip()
            if not text:
                continue
            sender = message.sender
            if sender is None:
                try:
                    sender = await message.get_sender()
                except Exception:
                    sender = None
            records.append((message.date, _sender_name(sender), text[:700]))
        return _render_recent_messages(source.name, list(reversed(records)))

    async def _on_private_text(self, event: Any) -> None:
        if not event.is_private:
            return
        if not await self._authorized(event, reply_denied=False):
            return
        if self._language() is None:
            text, buttons = self._language_picker()
            await event.reply(text, buttons=buttons)
            return
        event = self._localized_event(event)
        if event.sender_id in self._pending_alert_keywords_users:
            keywords = _parse_alert_keywords(event.raw_text)
            if not keywords:
                await event.reply("关键词无效，请发送逗号分隔的文字关键词。")
                return
            enabled, _ = self._alert_config()
            self.archive.set_state(
                CHECKIN_ALERT_STATE,
                json.dumps({"enabled": enabled, "keywords": list(keywords)}, ensure_ascii=False),
            )
            self._pending_alert_keywords_users.discard(event.sender_id)
            await event.reply("重大事件提醒关键词已保存。")
            return
        chat_id = self._pending_topic_users.get(event.sender_id)
        if chat_id is not None:
            keyword = " ".join(event.raw_text.split())[:80]
            if not keyword:
                await event.reply("关键词不能为空。")
                return
            subscriptions = self._topic_subscriptions()
            subscriptions = [item for item in subscriptions if not (item["chat_id"] == chat_id and item["keyword"].casefold() == keyword.casefold())]
            subscriptions.append({"chat_id": chat_id, "keyword": keyword, "last_sent": ""})
            self._save_topic_subscriptions(subscriptions)
            self._pending_topic_users.pop(event.sender_id, None)
            await event.reply("话题订阅已保存。发送 /topics 可管理。")
            return
        chat_id = self._pending_checkin_topic_users.get(event.sender_id)
        if chat_id is not None:
            raw_topic = event.raw_text.strip()
            try:
                topic_id = int(raw_topic)
            except ValueError:
                topic_id = -1
            target = self.available_checkin_targets.get(chat_id)
            if topic_id < 0 or (target is not None and target.target_kind == "bot" and topic_id != 0):
                await event.reply("Topic ID 无效；请发送非负整数，机器人目标只能发送 0。")
                return
            configs = self._checkin_configs()
            config = configs.get(chat_id)
            if config is None:
                self._pending_checkin_topic_users.pop(event.sender_id, None)
                await event.reply("签到目标已不存在，请重新发送 /checkin。")
                return
            configs[chat_id] = _replace_checkin(config, topic_id=topic_id or None)
            self._save_checkin_configs(configs)
            self._pending_checkin_topic_users.pop(event.sender_id, None)
            await event.reply("Topic 已保存。发送 0 可恢复主聊天。")
            return
        chat_id = self._pending_checkin_text_users.get(event.sender_id)
        if chat_id is not None:
            text = event.raw_text.strip()
            if not 1 <= len(text) <= MAX_CHECKIN_TEXT_LENGTH:
                await event.reply(
                    f"签到文本需要为 1-{MAX_CHECKIN_TEXT_LENGTH} 个字符，请重新发送。"
                )
                return
            configs = self._checkin_configs()
            config = configs.get(chat_id)
            if config is None:
                self._pending_checkin_text_users.pop(event.sender_id, None)
                await event.reply("签到目标已不存在，请重新发送 /checkin。")
                return
            configs[chat_id] = _replace_checkin(config, text=text)
            self._save_checkin_configs(configs)
            self._pending_checkin_text_users.pop(event.sender_id, None)
            await event.reply("签到文本已保存。发送 /checkin 可继续管理。")
            return
        chat_id = self._pending_checkin_schedule_users.get(event.sender_id)
        if chat_id is not None:
            schedule = _parse_schedule(event.raw_text)
            if schedule is None:
                await event.reply("时间无效，请发送 HH:MM，例如 08:30。")
                return
            configs = self._checkin_configs()
            config = configs.get(chat_id)
            if config is None:
                self._pending_checkin_schedule_users.pop(event.sender_id, None)
                await event.reply("签到目标已不存在，请重新发送 /checkin。")
                return
            hour, minute = schedule
            configs[chat_id] = _replace_checkin(
                config,
                hour=hour,
                minute=minute,
                attempt_day="",
                attempt_count=0,
                retry_at="",
                scheduled_for="",
            )
            self._save_checkin_configs(configs)
            self._pending_checkin_schedule_users.pop(event.sender_id, None)
            await event.reply(f"签到时间已设为 {hour:02d}:{minute:02d}（UTC+8）。")
            return
        if event.sender_id in self._pending_schedule_users:
            schedule = _parse_schedule(event.raw_text)
            if schedule is None:
                await event.reply("时间无效，请发送 HH:MM，例如 21:30。")
                return
            hour, minute = schedule
            self.archive.set_state("digest_hour", str(hour))
            self.archive.set_state("digest_minute", str(minute))
            self._pending_schedule_users.discard(event.sender_id)
            await event.reply(f"每日推送时间已设为 {hour:02d}:{minute:02d}（UTC+8）。")
            return
        if event.raw_text.startswith("/"):
            return
        await self._answer_question(event, event.raw_text.strip())

    async def _answer_question(self, event: Any, question: str) -> None:
        if not self._ai_enabled():
            await event.reply("AI 功能已关闭，暂不支持历史问答。")
            return
        progress = await event.reply("正在检索历史消息...")
        try:
            answer = await self._answer_question_value(question)
            await progress.delete()
            await _send_long(
                event,
                render_answer(answer, self._language() or "zh"),
            )
        except Exception as exc:
            log.exception("Question answering failed")
            job_key = f"ask:{event.chat_id}:{hashlib.sha256(question.encode()).hexdigest()[:24]}"
            self._enqueue_ai_retry_job(
                "ask",
                {"target": event.chat_id, "question": question[:2000]},
                exc,
                retry_count=0,
                job_key=job_key,
            )
            await progress.edit("查询失败，已加入 AI 重试队列；模型恢复后会自动重试。")

    async def _answer_question_value(self, question: str):
        terms = await self.llm.query_terms(question)
        messages = self.archive.search(tuple(self.sources), terms, self.settings.query_max_sources)
        if len(messages) < min(8, self.settings.query_max_sources):
            existing = {(m.chat_id, m.message_id) for m in messages}
            for item in self.archive.recent(tuple(self.sources), self.settings.query_max_sources):
                if (item.chat_id, item.message_id) not in existing:
                    messages.append(item)
                if len(messages) >= self.settings.query_max_sources:
                    break
        return await self.llm.answer(question, _redact_messages(messages))

    async def _authorized(self, event: Any, reply_denied: bool = True) -> bool:
        if event.sender_id in self.settings.allowed_user_ids:
            return True
        log.warning("Denied bot access for user id=%s", event.sender_id)
        if reply_denied:
            await event.reply(self._text("无权访问。"))
        return False

    async def _private_authorized(self, event: Any) -> bool:
        if not await self._authorized(event):
            return False
        if getattr(event, "is_private", False):
            if self._language() is None:
                text, buttons = self._language_picker()
                await event.reply(text, buttons=buttons)
                return False
            return True
        await event.reply(self._text("请私聊机器人使用此命令。"))
        return False

    def _digest_schedule(self) -> tuple[int, int]:
        return (
            _state_int_in_range(
                self.archive.get_state("digest_hour"),
                self.settings.summary_hour,
                0,
                23,
            ),
            _state_int_in_range(
                self.archive.get_state("digest_minute"),
                self.settings.summary_minute,
                0,
                59,
            ),
        )

    def _digest_enabled(self) -> bool:
        return self.archive.get_state("digest_enabled") != "0"

    def _content_state(self) -> tuple[dict[int, str], dict[int, tuple[str, dt.date]]]:
        return (
            _content_overrides_from_state(self.archive.get_state(CONTENT_OVERRIDES_STATE)),
            _content_classifications_from_state(
                self.archive.get_state(CONTENT_CLASSIFICATIONS_STATE)
            ),
        )

    def _checkin_configs(self) -> dict[int, CheckinConfig]:
        return _checkin_configs_from_state(self.archive.get_state(CHECKIN_CONFIGS_STATE))

    def _save_checkin_configs(self, configs: dict[int, CheckinConfig]) -> None:
        self.archive.set_state(
            CHECKIN_CONFIGS_STATE,
            json.dumps(
                {
                    str(chat_id): _checkin_config_to_json(config)
                    for chat_id, config in sorted(configs.items())
                },
                ensure_ascii=False,
            ),
        )

    def _alert_config(self) -> tuple[bool, tuple[str, ...]]:
        try:
            raw = json.loads(self.archive.get_state(CHECKIN_ALERT_STATE) or "{}")
        except json.JSONDecodeError:
            raw = {}
        if not isinstance(raw, dict):
            raw = {}
        enabled = bool(raw.get("enabled", True))
        keywords = _parse_alert_keywords(raw.get("keywords", ALERT_KEYWORDS_DEFAULT))
        return enabled, keywords or _parse_alert_keywords(ALERT_KEYWORDS_DEFAULT)

    def _alert_topic_ignored(self, chat_id: int, topic: str) -> bool:
        try:
            raw = json.loads(self.archive.get_state(ALERT_IGNORED_TOPICS_STATE) or "{}")
        except json.JSONDecodeError:
            return False
        if not isinstance(raw, dict):
            return False
        topics = raw.get(str(chat_id), [])
        if not isinstance(topics, list):
            return False
        fingerprint = _alert_topic_fingerprint(topic)
        return fingerprint in {str(item)[:100] for item in topics}

    def _save_alert_feedback(self, chat_id: int, topic: str, feedback: str) -> None:
        fingerprint = _alert_topic_fingerprint(topic)
        if not fingerprint or feedback not in {"important", "ignore"}:
            raise ValueError("invalid alert feedback")
        try:
            feedbacks = json.loads(self.archive.get_state(ALERT_FEEDBACK_STATE) or "{}")
        except json.JSONDecodeError:
            feedbacks = {}
        if not isinstance(feedbacks, dict):
            feedbacks = {}
        feedbacks.setdefault(str(chat_id), {})[fingerprint] = feedback
        self.archive.set_state(ALERT_FEEDBACK_STATE, json.dumps(feedbacks, ensure_ascii=False))
        if feedback != "ignore":
            return
        try:
            ignored = json.loads(self.archive.get_state(ALERT_IGNORED_TOPICS_STATE) or "{}")
        except json.JSONDecodeError:
            ignored = {}
        if not isinstance(ignored, dict):
            ignored = {}
        topics = ignored.setdefault(str(chat_id), [])
        if not isinstance(topics, list):
            topics = []
            ignored[str(chat_id)] = topics
        if fingerprint not in topics:
            topics.append(fingerprint)
        ignored[str(chat_id)] = topics[-50:]
        self.archive.set_state(ALERT_IGNORED_TOPICS_STATE, json.dumps(ignored, ensure_ascii=False))

    async def _refresh_dialogs(self) -> int:
        async with self._refresh_lock:
            await self._discover_source_chats()
            await self._resolve_sources()
            return len(self.available_checkin_targets)

    def _create_backup(self) -> Path:
        backup_dir = self.settings.data_dir / "backups"
        stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        path = backup_dir / f"messages-{stamp}.db"
        self.archive.backup_to(path)
        return path

    def _prune_backups(self, keep: int = 7) -> None:
        backup_dir = self.settings.data_dir / "backups"
        paths = sorted(backup_dir.glob("messages-*.db"), key=lambda path: path.stat().st_mtime, reverse=True)
        for path in paths[keep:]:
            try:
                path.unlink()
            except OSError:
                log.warning("Unable to prune backup %s", path)

    async def _ensure_checkin(self, chat_id: int) -> None:
        async with self._checkin_lock:
            configs = self._checkin_configs()
            configs.setdefault(chat_id, CheckinConfig())
            self._save_checkin_configs(configs)

    async def _send_checkin(self, chat_id: int, mark_today: bool) -> None:
        async with self._checkin_lock:
            if not hasattr(self, "_checkin_sent_message_ids"):
                self._checkin_sent_message_ids = {}
            configs = self._checkin_configs()
            config = configs.get(chat_id)
            target = self.available_checkin_targets.get(chat_id)
            if config is None or target is None:
                raise ValueError("check-in target is unavailable")
            sent_at = dt.datetime.now(ZoneInfo(self.settings.timezone))
            day = sent_at.date().isoformat()
            log.info(
                "Check-in dispatch started chat_id=%s target_kind=%s scheduled=%s",
                chat_id,
                target.target_kind,
                mark_today,
            )
            waiter: asyncio.Future[tuple[str, str]] = asyncio.get_running_loop().create_future()
            self._checkin_waiters[(chat_id, day)] = waiter
            private_target = await self._checkin_private_bot_target(target, config.text)
            private_cursor: int | None = None
            if private_target is not None:
                private_cursor = await self._latest_checkin_private_message_id(
                    private_target[0], chat_id
                )
            private_poll_task: asyncio.Task[None] | None = None
            try:
                send_kwargs: dict[str, Any] = {"link_preview": False}
                if target.target_kind == "group" and config.topic_id:
                    send_kwargs["reply_to"] = config.topic_id
                sent_message = await self.user.send_message(target.entity, config.text, **send_kwargs)
                sent_id = getattr(sent_message, "id", None)
                if isinstance(sent_id, int):
                    self._checkin_sent_message_ids[(chat_id, day)] = sent_id
                if private_target is not None and private_cursor is not None:
                    private_poll_task = asyncio.create_task(
                        self._poll_checkin_private_reply(
                            chat_id=chat_id,
                            private_entity=private_target[0],
                            private_chat_id=private_target[1],
                            after_message_id=private_cursor,
                            waiter=waiter,
                        ),
                        name=f"checkin-private-verification-{chat_id}",
                    )
                    log.info(
                        "Check-in private verifier armed chat_id=%s private_chat_id=%s "
                        "after_message_id=%s",
                        chat_id,
                        private_target[1],
                        private_cursor,
                    )
            except Exception as exc:
                self._checkin_waiters.pop((chat_id, day), None)
                self._checkin_sent_message_ids.pop((chat_id, day), None)
                detail = _safe_error(exc)
                configs[chat_id] = _append_checkin_record(config, "send_failed", detail, sent_at)
                self._save_checkin_configs(configs)
                log.warning(
                    "Check-in dispatch failed chat_id=%s error_type=%s",
                    chat_id,
                    type(exc).__name__,
                )
                raise

            try:
                status, detail = await asyncio.wait_for(
                    waiter, timeout=CHECKIN_VERIFY_TIMEOUT_SECONDS
                )
            except asyncio.TimeoutError:
                detail = "已发送，等待窗口内未发现明确成功回复"
                if private_target is not None and private_cursor is not None:
                    detail = "已发送；群内及目标 Bot 私聊均未发现明确成功回复"
                status = "sent_unverified"
            finally:
                if private_poll_task is not None:
                    private_poll_task.cancel()
                    await asyncio.gather(private_poll_task, return_exceptions=True)
                self._checkin_waiters.pop((chat_id, day), None)
                self._checkin_sent_message_ids.pop((chat_id, day), None)

            latest = self._checkin_configs().get(chat_id, config)
            latest = _append_checkin_record(latest, status, detail, sent_at)
            if mark_today and status in {"verified", "sent_unverified"}:
                latest = _replace_checkin(
                    latest,
                    last_success_day=day,
                    attempt_day=day,
                    attempt_count=0,
                    retry_at="",
                    scheduled_for="",
                )
            self._save_checkin_configs({**self._checkin_configs(), chat_id: latest})
            log.info(
                "Check-in verification finished chat_id=%s status=%s detail_chars=%d",
                chat_id,
                status,
                len(detail),
            )
            if status == "failed":
                raise CheckinVerificationError(detail)
            if status == "send_failed":
                raise CheckinVerificationError(detail)

    async def _checkin_private_bot_target(
        self, target: SourceChat, checkin_text: str
    ) -> tuple[Any, int] | None:
        """Resolve the Bot private chat that may carry this check-in result."""
        if target.target_kind == "bot":
            return target.entity, target.chat_id
        username = _checkin_bot_username(checkin_text)
        if username is None:
            return None
        try:
            entity = await self.user.get_entity(username)
            if not getattr(entity, "bot", False):
                log.warning(
                    "Check-in private verifier rejected non-bot target chat_id=%s",
                    target.chat_id,
                )
                return None
            private_chat_id = int(await self.user.get_peer_id(entity))
        except Exception as exc:
            log.warning(
                "Check-in private verifier could not resolve target chat_id=%s error_type=%s",
                target.chat_id,
                type(exc).__name__,
            )
            return None
        return entity, private_chat_id

    async def _latest_checkin_private_message_id(
        self, private_entity: Any, chat_id: int
    ) -> int | None:
        """Capture a fail-closed cursor so an old private reply cannot verify today."""
        try:
            async for message in self.user.iter_messages(private_entity, limit=1):
                message_id = getattr(message, "id", None)
                return message_id if isinstance(message_id, int) else 0
        except Exception as exc:
            log.warning(
                "Check-in private verifier cursor failed chat_id=%s error_type=%s",
                chat_id,
                type(exc).__name__,
            )
            return None
        return 0

    async def _poll_checkin_private_reply(
        self,
        *,
        chat_id: int,
        private_entity: Any,
        private_chat_id: int,
        after_message_id: int,
        waiter: asyncio.Future[tuple[str, str]],
    ) -> None:
        """Use only new inbound Bot PMs as a second verification channel."""
        started = time.monotonic()
        logged_error = False
        seen_message_ids: set[int] = set()
        while not waiter.done():
            try:
                async for message in self.user.iter_messages(
                    private_entity, limit=CHECKIN_PRIVATE_POLL_MESSAGE_LIMIT
                ):
                    message_id = getattr(message, "id", None)
                    if not isinstance(message_id, int) or message_id <= after_message_id:
                        continue
                    if message_id in seen_message_ids:
                        continue
                    seen_message_ids.add(message_id)
                    if getattr(message, "out", False):
                        continue
                    text = (
                        getattr(message, "raw_text", "")
                        or getattr(message, "message", "")
                        or ""
                    ).strip()
                    status = _checkin_verification_status(
                        text,
                        from_bot=True,
                        target_kind="bot",
                    )
                    if status is None:
                        log.info(
                            "Check-in private bot reply observed without decision "
                            "chat_id=%s private_chat_id=%s message_id=%s",
                            chat_id,
                            private_chat_id,
                            message_id,
                        )
                        continue
                    if not waiter.done():
                        waiter.set_result((status, text[:300]))
                        log.info(
                            "Check-in private bot reply verified chat_id=%s private_chat_id=%s "
                            "status=%s message_id=%s elapsed_ms=%d",
                            chat_id,
                            private_chat_id,
                            status,
                            message_id,
                            int((time.monotonic() - started) * 1000),
                        )
                    return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not logged_error:
                    log.warning(
                        "Check-in private verifier poll failed chat_id=%s error_type=%s",
                        chat_id,
                        type(exc).__name__,
                    )
                    logged_error = True
            await asyncio.sleep(CHECKIN_PRIVATE_POLL_INTERVAL_SECONDS)

    async def _observe_checkin_message(self, event: Any) -> None:
        # The user's own outbound command is not a verification response. This
        # matters for direct Bot targets where the target kind is otherwise
        # trusted before the Bot has had a chance to reply.
        if getattr(event, "out", False):
            return
        chat_id = getattr(event, "chat_id", None)
        if chat_id is None:
            return
        configs = self._checkin_configs()
        if int(chat_id) not in configs:
            return
        key = (int(chat_id), dt.datetime.now(ZoneInfo(self.settings.timezone)).date().isoformat())
        waiter = self._checkin_waiters.get(key)
        if waiter is None or waiter.done():
            return
        text = (getattr(event, "raw_text", "") or "").strip()
        if not text:
            return
        target = self.available_checkin_targets.get(int(chat_id))
        sender = getattr(getattr(event, "message", None), "sender", None)
        if sender is None:
            sender = getattr(event, "sender", None)
        sender_unresolved = sender is None
        from_bot = bool(getattr(sender, "bot", False))
        reply_to_id = getattr(getattr(event, "message", None), "reply_to_msg_id", None)
        sent_id = getattr(self, "_checkin_sent_message_ids", {}).get(key)
        # Only use reply linkage as a fallback when sender resolution failed.
        # A known human replying to our message must stay untrusted.
        direct_reply = sender_unresolved and isinstance(sent_id, int) and reply_to_id == sent_id
        status = _checkin_verification_status(
            text,
            from_bot=from_bot,
            target_kind=target.target_kind if target is not None else None,
            direct_reply=direct_reply,
        )
        if status is not None:
            waiter.set_result((status, text[:300]))

    async def _suggest_checkin_from_message(self, event: Any) -> None:
        if not self._ai_enabled():
            return
        chat_id = getattr(event, "chat_id", None)
        source = self.available_sources.get(chat_id)
        text = (getattr(event, "raw_text", "") or "").strip()
        if source is None or not text or len(text) > MAX_CHECKIN_TEXT_LENGTH:
            return
        sender = getattr(getattr(event, "message", None), "sender", None)
        if sender is None:
            sender = getattr(event, "sender", None)
        if getattr(sender, "bot", False):
            self._record_checkin_suggestion_bot_reply(event, text)
            return
        if getattr(sender, "id", None) == self._user_id:
            return
        if not _is_checkin_suggestion_candidate(text):
            return
        day = dt.datetime.now(ZoneInfo(self.settings.timezone)).date().isoformat()
        key = (int(chat_id), day)
        if (
            key in self._checkin_suggestion_days
            or int(chat_id) in self._checkin_configs()
            or self._checkin_suggestion_ignored(int(chat_id), dt.date.fromisoformat(day))
        ):
            return
        message = getattr(event, "message", None)
        message_id = getattr(message, "id", None)
        if not isinstance(message_id, int):
            return
        candidate_key = (int(chat_id), message_id)
        if candidate_key in self._checkin_suggestion_candidates:
            return
        source_time = _event_message_time(event)
        self._checkin_suggestion_candidates[candidate_key] = CheckinSuggestionCandidate(
            chat_id=int(chat_id),
            message_id=message_id,
            source_name=source.name,
            source_username=source.username,
            source_sender=_sender_name(sender),
            source_time=source_time,
            source_text=text,
        )
        task = asyncio.create_task(
            self._analyze_checkin_suggestion(candidate_key), name="checkin-suggestion"
        )
        self._checkin_suggestion_tasks.add(task)
        task.add_done_callback(self._checkin_suggestion_tasks.discard)

    def _record_checkin_suggestion_bot_reply(self, event: Any, text: str) -> None:
        message = getattr(event, "message", None)
        reply_to = getattr(message, "reply_to_msg_id", None)
        chat_id = getattr(event, "chat_id", None)
        if not isinstance(chat_id, int) or not isinstance(reply_to, int):
            return
        candidate = self._checkin_suggestion_candidates.get((chat_id, reply_to))
        if candidate is not None and not candidate.bot_reply:
            candidate.bot_reply = text[:MAX_CHECKIN_TEXT_LENGTH]

    async def _analyze_checkin_suggestion(
        self, candidate_key: tuple[int, int], *, wait_for_bot_reply: bool = True, deferred: bool = False
    ) -> None:
        try:
            if not self._ai_enabled():
                return
            if wait_for_bot_reply:
                await asyncio.sleep(CHECKIN_SUGGESTION_REPLY_WAIT_SECONDS)
            attempt = 0
            while True:
                candidate = self._checkin_suggestion_candidates.get(candidate_key)
                if candidate is None or not candidate.bot_reply:
                    self._checkin_suggestion_candidates.pop(candidate_key, None)
                    if deferred:
                        self.archive.delete_deferred_checkin_suggestion(*candidate_key)
                    return
                max_age = CHECKIN_SUGGESTION_DEFERRED_MAX_AGE if deferred else CHECKIN_SUGGESTION_MAX_AGE
                if _checkin_suggestion_expired(candidate.source_time, max_age=max_age):
                    self._checkin_suggestion_candidates.pop(candidate_key, None)
                    if deferred:
                        self.archive.delete_deferred_checkin_suggestion(*candidate_key)
                    log.info("Dropping expired check-in suggestion candidate=%s", candidate_key)
                    return
                day = dt.datetime.now(ZoneInfo(self.settings.timezone)).date().isoformat()
                key = (candidate.chat_id, day)
                if (
                    key in self._checkin_suggestion_days
                    or candidate.chat_id in self._checkin_configs()
                    or self._checkin_suggestion_ignored(candidate.chat_id, dt.date.fromisoformat(day))
                ):
                    self._checkin_suggestion_candidates.pop(candidate_key, None)
                    if deferred:
                        self.archive.delete_deferred_checkin_suggestion(*candidate_key)
                    return

                # The public status probe is only a back-pressure signal. An unknown or
                # stale probe must never discard evidence; the real API remains authoritative.
                if await self._checkin_ai_unavailable():
                    delay = _checkin_suggestion_retry_delay(attempt)
                    attempt += 1
                    log.warning(
                        "Configured AI models are unavailable according to status.input.im; "
                        "retrying check-in candidate=%s in %ss",
                        candidate_key,
                        delay,
                    )
                    await asyncio.sleep(delay)
                    continue

                try:
                    log.info(
                        "AI check-in suggestion started chat_id=%s message_id=%s deferred=%s attempt=%d",
                        candidate.chat_id,
                        candidate.message_id,
                        deferred,
                        attempt + 1,
                    )
                    decision = await self.llm.assess_checkin_suggestion(
                        candidate.source_name,
                        candidate.source_sender,
                        candidate.source_time,
                        _redact_for_llm(candidate.source_text),
                        _redact_for_llm(candidate.bot_reply),
                    )
                    log.info(
                        "AI check-in suggestion decided chat_id=%s message_id=%s should_suggest=%s confidence=%s",
                        candidate.chat_id,
                        candidate.message_id,
                        decision.should_suggest,
                        decision.confidence or "none",
                    )
                except Exception as exc:
                    if not _is_retryable_checkin_ai_error(exc) and not _is_deferred_checkin_ai_error(exc):
                        self._checkin_suggestion_candidates.pop(candidate_key, None)
                        if deferred:
                            self.archive.delete_deferred_checkin_suggestion(*candidate_key)
                        log.exception("Check-in suggestion analysis failed permanently for candidate=%s", candidate_key)
                        return
                    delay = _checkin_suggestion_retry_delay(attempt)
                    attempt += 1
                    if _is_deferred_checkin_ai_error(exc) and attempt > _CHECKIN_SUGGESTION_BACKOFF_ATTEMPTS:
                        self._checkin_suggestion_candidates.pop(candidate_key, None)
                        self._defer_checkin_suggestion(candidate, exc, retry_count=attempt)
                        log.warning(
                            "Persisting check-in suggestion candidate=%s until status.input.im reports a model available: %s",
                            candidate_key,
                            _safe_error(exc),
                        )
                        return
                    log.warning(
                        "Temporary AI failure for check-in candidate=%s; retrying in %ss: %s",
                        candidate_key,
                        delay,
                        _safe_error(exc),
                    )
                    await asyncio.sleep(delay)
                    continue

                self._checkin_suggestion_candidates.pop(candidate_key, None)
                if deferred:
                    self.archive.delete_deferred_checkin_suggestion(*candidate_key)
                if not decision.should_suggest or not _is_literal_checkin_proposal(
                    decision.proposed_text, candidate.source_text
                ):
                    return
                self._checkin_suggestion_days.add(key)
                self._save_checkin_suggestion(candidate, decision, day)
                source_link = _telegram_message_link(
                    candidate.chat_id, candidate.source_username, candidate.message_id
                )
                stamp = candidate.source_time.astimezone(ZoneInfo(self.settings.timezone)).strftime(
                    "%Y-%m-%d %H:%M %Z"
                )
                await self._send_bot_message(
                    self.settings.summary_target,
                    (
                        "检测到可复用的签到操作，请确认是否部署。\n"
                        f"群组：{candidate.source_name}\n"
                        f"源消息（{stamp}，{candidate.source_sender}）：{candidate.source_text[:300]}\n"
                        f"Bot 回复：{candidate.bot_reply[:500]}\n"
                        f"AI 判断（高置信）：{decision.reason}\n"
                        f"建议自动发送：{decision.proposed_text}"
                        + (f"\n来源链接：{source_link}" if source_link else "")
                    ),
                    buttons=[
                        [
                            Button.inline("同意并部署", data=f"ks:{candidate.chat_id}".encode()),
                            Button.inline("今天忽略", data=f"ki:{candidate.chat_id}".encode()),
                        ],
                        [
                            Button.inline("7 天忽略", data=f"k7:{candidate.chat_id}".encode()),
                            Button.inline("永久忽略", data=f"kx:{candidate.chat_id}".encode()),
                        ],
                    ],
                    link_preview=False,
                )
                return
        except Exception:
            log.exception("Check-in suggestion analysis failed for candidate=%s", candidate_key)

    def _defer_checkin_suggestion(
        self, candidate: CheckinSuggestionCandidate, exc: Exception, *, retry_count: int = 0
    ) -> None:
        now = dt.datetime.now(ZoneInfo(self.settings.timezone))
        self.archive.defer_checkin_suggestion(
            DeferredCheckinSuggestion(
                chat_id=candidate.chat_id,
                message_id=candidate.message_id,
                source_name=candidate.source_name,
                source_username=candidate.source_username,
                source_sender=candidate.source_sender,
                source_time=candidate.source_time,
                source_text=candidate.source_text,
                bot_reply=candidate.bot_reply,
                retry_after=now,
                retry_count=retry_count,
                last_error=_safe_error(exc),
            )
        )

    async def _retry_deferred_checkin_suggestions(
        self, now: dt.datetime, *, force: bool = False
    ) -> tuple[bool | None, int]:
        if not self._ai_enabled():
            self._prune_ai_retry_state(now.astimezone(dt.timezone.utc))
            return None, 0
        status = await self._checkin_ai_status_available()
        last_status = getattr(self, "_checkin_ai_last_status", None)
        recovered = status is True and last_status is not True
        self._checkin_ai_last_status = status if status is not None else last_status
        if status is not True or (not force and not recovered):
            return status, 0
        launched = 0
        for saved in self.archive.deferred_checkin_suggestions():
            candidate_key = (saved.chat_id, saved.message_id)
            if candidate_key in self._checkin_suggestion_candidates:
                continue
            if _checkin_suggestion_expired(
                saved.source_time, max_age=CHECKIN_SUGGESTION_DEFERRED_MAX_AGE
            ):
                self.archive.delete_deferred_checkin_suggestion(*candidate_key)
                log.info("Dropping expired deferred check-in suggestion candidate=%s", candidate_key)
                continue
            day = now.date()
            if (
                saved.chat_id in self._checkin_configs()
                or self._checkin_suggestion_ignored(saved.chat_id, day)
            ):
                self.archive.delete_deferred_checkin_suggestion(*candidate_key)
                continue
            self.archive.reschedule_deferred_checkin_suggestion(*candidate_key, now)
            self._checkin_suggestion_candidates[candidate_key] = CheckinSuggestionCandidate(
                chat_id=saved.chat_id,
                message_id=saved.message_id,
                source_name=saved.source_name,
                source_username=saved.source_username,
                source_sender=saved.source_sender,
                source_time=saved.source_time,
                source_text=saved.source_text,
                bot_reply=saved.bot_reply,
            )
            task = asyncio.create_task(
                self._analyze_checkin_suggestion(candidate_key, wait_for_bot_reply=False, deferred=True),
                name="deferred-checkin-suggestion",
            )
            self._checkin_suggestion_tasks.add(task)
            task.add_done_callback(self._checkin_suggestion_tasks.discard)
            launched += 1
        return True, launched

    async def _retry_ai_jobs(self, now: dt.datetime, *, force: bool = False) -> tuple[bool | None, int]:
        if not self._ai_enabled():
            self._prune_ai_retry_state(now.astimezone(dt.timezone.utc))
            return None, 0
        status = await self._checkin_ai_status_available()
        last_status = getattr(self, "_ai_retry_last_status", None)
        recovered = status is True and last_status is not True
        self._ai_retry_last_status = status if status is not None else last_status
        if status is not True or (not force and not recovered):
            if force:
                log.info("AI retry request skipped provider_status=%s", status)
            return status, 0
        launched = 0
        tasks = getattr(self, "_ai_retry_tasks", None)
        if tasks is None:
            tasks = self._ai_retry_tasks = set()
        for job in self.archive.ai_retry_jobs():
            if _checkin_suggestion_expired(job.created_at, max_age=AI_RETRY_MAX_AGE):
                self.archive.delete_ai_retry_job(job.job_key)
                continue
            task = asyncio.create_task(self._run_ai_retry_job(job), name=f"ai-retry-{job.kind}")
            tasks.add(task)
            task.add_done_callback(tasks.discard)
            launched += 1
        log.info("AI retry jobs launched count=%d recovered=%s forced=%s", launched, recovered, force)
        return True, launched

    async def _run_ai_retry_job(self, job: AIRetryJob) -> None:
        try:
            payload = json.loads(job.payload)
            if not isinstance(payload, dict):
                raise ValueError("invalid AI retry payload")
            chat_id = int(payload.get("chat_id")) if payload.get("chat_id") is not None else None
            source = self.sources.get(chat_id) if chat_id is not None else None
            if job.kind in {"alert", "topic"}:
                if source is None:
                    self.archive.delete_ai_retry_job(job.job_key)
                    return
                message_time = dt.datetime.fromisoformat(str(payload["message_time"]))
                event = SimpleNamespace(
                    chat_id=source.chat_id,
                    is_group=True,
                    message=SimpleNamespace(id=payload.get("message_id"), date=message_time),
                )
                if job.kind == "alert":
                    await self._analyze_alert(source, str(payload["text"]), event, tuple(payload.get("signals", ())))
                else:
                    await self._notify_topic_subscriptions(
                        source, str(payload["text"]), event, message_time, dt.datetime.now(dt.timezone.utc)
                    )
                return
            if job.kind == "content":
                if source is None:
                    self.archive.delete_ai_retry_job(job.job_key)
                    return
                await self._classify_sources((source,), force=True)
                return
            if job.kind == "digest":
                async def send_digest() -> bool:
                    await self._send_digest_with_mode(
                        self.settings.summary_target, advance_cursors=True
                    )
                    return True

                result = await self._run_ai_with_persistence(
                    "digest",
                    payload,
                    send_digest,
                    job_key=job.job_key,
                    initial_attempt=int(job.retry_count),
                )
                if result is True:
                    self.archive.set_state("last_digest_day", str(payload.get("day", "")))
                    self.archive.set_state("digest_retry_at", "")
                return
            if job.kind == "ask":
                target = payload.get("target")
                question = str(payload.get("question", "")).strip()
                if target is None or not question:
                    self.archive.delete_ai_retry_job(job.job_key)
                    return
                answer = await self._run_ai_with_persistence(
                    "ask",
                    payload,
                    lambda: self._answer_question_value(question),
                    job_key=job.job_key,
                    initial_attempt=int(job.retry_count),
                )
                if answer is not None:
                    await _send_long(
                        self.bot,
                        render_answer(answer, self._language() or "zh"),
                        target=target,
                    )
                return
            self.archive.delete_ai_retry_job(job.job_key)
        except Exception:
            log.exception("AI retry job failed kind=%s key=%s", job.kind, job.job_key)

    async def _checkin_ai_unavailable(self) -> bool:
        return await self._checkin_ai_status_available() is False

    async def _checkin_ai_status_available(self) -> bool | None:
        models = list(getattr(self.settings, "llm_models", ()))
        if not models:
            primary_model = getattr(self.settings, "llm_model", "")
            if not primary_model:
                return None
            models = [primary_model]
            fallback_model = getattr(self.settings, "llm_fallback_model", None)
            if fallback_model:
                models.extend(item.strip() for item in fallback_model.split(",") if item.strip())
        try:
            timeout = aiohttp.ClientTimeout(total=CHECKIN_SUGGESTION_STATUS_TIMEOUT_SECONDS)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(
                    CHECKIN_SUGGESTION_STATUS_URL,
                    headers={"Accept": "application/json"},
                ) as response:
                    if response.status != 200:
                        log.warning("AI status probe returned http_status=%s", response.status)
                        return None
                    payload = await response.json(content_type=None)
        except Exception as exc:
            log.warning("Unable to read AI status source: %s", _safe_error(exc))
            return None
        available = _checkin_status_available(payload, models)
        previous = getattr(self, "_provider_status_last_logged", object())
        if available != previous:
            log.info(
                "AI status probe changed availability=%s models=%s",
                available,
                ",".join(models),
            )
            self._provider_status_last_logged = available
        return available

    async def _run_ai_with_persistence(
        self,
        kind: str,
        payload: dict[str, Any],
        operation: Any,
        *,
        job_key: str | None = None,
        initial_attempt: int = 0,
    ) -> Any | None:
        """Retry a background AI operation, then persist it for /retry."""
        if not self._ai_enabled():
            return None
        attempt = initial_attempt
        while True:
            started = time.monotonic()
            log.info(
                "AI operation attempt kind=%s attempt=%d job_key=%s",
                kind,
                attempt + 1,
                job_key or "auto",
            )
            try:
                result = await operation()
            except Exception as exc:
                delay = _checkin_suggestion_retry_delay(attempt)
                attempt += 1
                if attempt > _CHECKIN_SUGGESTION_BACKOFF_ATTEMPTS:
                    self._enqueue_ai_retry_job(
                        kind, payload, exc, retry_count=attempt, job_key=job_key
                    )
                    log.warning(
                        "Persisting AI retry job kind=%s key=%s after %s attempts: %s",
                        kind,
                        job_key or "auto",
                        attempt,
                        _safe_error(exc),
                    )
                    return None
                log.warning(
                    "Temporary AI failure kind=%s; retrying in %ss: %s",
                    kind,
                    delay,
                    _safe_error(exc),
                )
                await asyncio.sleep(delay)
                continue
            if job_key is not None:
                self.archive.delete_ai_retry_job(job_key)
            log.info(
                "AI operation completed kind=%s attempt=%d elapsed_ms=%d persisted_job=%s",
                kind,
                attempt + 1,
                (time.monotonic() - started) * 1000,
                bool(job_key),
            )
            return result

    def _enqueue_ai_retry_job(
        self,
        kind: str,
        payload: dict[str, Any],
        exc: Exception,
        *,
        retry_count: int,
        job_key: str | None = None,
    ) -> str:
        now = dt.datetime.now(dt.timezone.utc)
        key = job_key or f"{kind}:{now.timestamp()}"
        self.archive.enqueue_ai_retry_job(
            AIRetryJob(
                job_key=key,
                kind=kind,
                payload=json.dumps(payload, ensure_ascii=False),
                retry_after=now,
                retry_count=retry_count,
                last_error=_safe_error(exc),
                created_at=now,
            )
        )
        log.info("AI retry job persisted kind=%s key=%s retry_count=%d", kind, key, retry_count)
        return key

    def _save_checkin_suggestion(
        self, candidate: CheckinSuggestionCandidate, decision: CheckinSuggestionDecision, day: str
    ) -> None:
        try:
            saved = json.loads(self.archive.get_state(CHECKIN_SUGGESTION_STATE) or "{}")
        except json.JSONDecodeError:
            saved = {}
        if not isinstance(saved, dict):
            saved = {}
        saved[str(candidate.chat_id)] = {
            "day": day,
            "text": decision.proposed_text,
        }
        self.archive.set_state(
            CHECKIN_SUGGESTION_STATE,
            json.dumps(saved, ensure_ascii=False),
        )

    def _checkin_suggestion_ignored(self, chat_id: int, today: dt.date) -> bool:
        try:
            values = json.loads(self.archive.get_state(CHECKIN_SUGGESTION_IGNORES_STATE) or "{}")
        except json.JSONDecodeError:
            return False
        if not isinstance(values, dict):
            return False
        item = values.get(str(chat_id))
        if not isinstance(item, dict):
            return False
        if bool(item.get("permanent")):
            return True
        try:
            return dt.date.fromisoformat(str(item.get("until", ""))) >= today
        except ValueError:
            return False

    def _set_checkin_suggestion_ignore(
        self, chat_id: int, *, until: dt.date | None, permanent: bool
    ) -> None:
        try:
            values = json.loads(self.archive.get_state(CHECKIN_SUGGESTION_IGNORES_STATE) or "{}")
        except json.JSONDecodeError:
            values = {}
        if not isinstance(values, dict):
            values = {}
        values[str(chat_id)] = {
            "permanent": permanent,
            "until": "" if permanent or until is None else until.isoformat(),
        }
        self.archive.set_state(
            CHECKIN_SUGGESTION_IGNORES_STATE, json.dumps(values, ensure_ascii=False)
        )

    async def _notify_checkin_failure(self, chat_id: int, detail: str) -> None:
        config = self._checkin_configs().get(chat_id)
        escalation = ""
        if config is not None and config.failure_streak >= CHECKIN_FAILURE_ESCALATION_DAYS:
            escalation = (
                f"\n升级提醒：该目标已连续失败 {config.failure_streak} 天，"
                "请检查目标是否改名、命令是否失效或 Bot 是否异常。"
            )
        await self._send_bot_message(
            self.settings.summary_target,
            f"自动签到失败：{self._checkin_label(chat_id)}\n{detail[:500]}{escalation}",
            buttons=self._checkin_failure_buttons(chat_id),
            link_preview=False,
        )

    def _checkin_failure_buttons(self, chat_id: int) -> list[list[Any]]:
        return [
            [
                Button.inline("继续保留", data=f"ku:{chat_id}".encode()),
                Button.inline("关闭自动签到", data=f"kv:{chat_id}".encode()),
            ],
            [Button.inline("移除签到目标", data=f"kw:{chat_id}".encode())],
        ]

    async def _notify_checkin_unverified(self, chat_id: int, config: CheckinConfig) -> None:
        if config.unverified_streak < CHECKIN_UNVERIFIED_ESCALATION_DAYS:
            return
        if config.unverified_streak % CHECKIN_UNVERIFIED_ESCALATION_DAYS:
            return
        await self._send_bot_message(
            self.settings.summary_target,
            (
                f"自动签到连续 {config.unverified_streak} 天未检测到明确成功回复："
                f"{self._checkin_label(chat_id)}\n"
                "消息可能已成功，但 Bot 回复超出 20 秒或格式未被识别。请选择继续保留、关闭或移除。"
            ),
            buttons=self._checkin_failure_buttons(chat_id),
            link_preview=False,
        )

    async def _schedule_alert_analysis(self, event: Any) -> None:
        if not self._ai_enabled():
            return
        enabled, keywords = self._alert_config()
        subscriptions = self._topic_subscriptions()
        if not enabled and not subscriptions:
            return
        if not getattr(event, "is_group", False):
            return
        source = self.sources.get(getattr(event, "chat_id", None))
        text = (getattr(event, "raw_text", "") or "").strip()
        if source is None or len(text) < ALERT_MIN_CANDIDATE_LENGTH:
            return
        message_time = _event_message_time(event)
        now = dt.datetime.now(dt.timezone.utc)
        if now - message_time > ALERT_MAX_MESSAGE_AGE:
            return
        lowered = text.casefold()
        signals = _matching_alert_signals(lowered, keywords) if enabled else ()
        topic_match = any(
            int(item["chat_id"]) == source.chat_id
            and str(item["keyword"]).casefold() in lowered
            for item in subscriptions
        )
        if not signals and not topic_match:
            return
        if signals and not _is_alert_candidate(text, signals):
            return
        task = asyncio.create_task(
            self._analyze_alert(source, text, event, signals), name="ai-event-alert"
        )
        self._alert_tasks.add(task)
        task.add_done_callback(self._alert_tasks.discard)

    async def _analyze_alert(
        self, source: SourceChat, text: str, event: Any, signals: Sequence[str]
    ) -> None:
        try:
            now = dt.datetime.now(dt.timezone.utc)
            message_time = _event_message_time(event)
            context = self.archive.recent((source.chat_id,), ALERT_CONTEXT_MESSAGES)
            message_id = getattr(getattr(event, "message", None), "id", None)
            payload = {
                "chat_id": source.chat_id,
                "message_id": message_id,
                "source_name": source.name,
                "source_username": source.username,
                "text": text[:MAX_CHECKIN_TEXT_LENGTH],
                "signals": list(signals),
                "message_time": message_time.isoformat(),
            }
            job_key = f"alert:{source.chat_id}:{message_id}" if message_id else None
            decision = await self._run_ai_with_persistence(
                "alert",
                payload,
                lambda: self.llm.detect_event(
                    source.name, _redact_for_llm(text), _redact_messages(context), message_time, now
                ),
                job_key=job_key,
            )
            if decision is None:
                return
            if decision.alert:
                async with self._alert_lock:
                    if self._is_duplicate_alert(source.chat_id, decision, now):
                        log.info(
                            "Suppressed repeated event alert for chat id=%s topic=%s signals=%s",
                            source.chat_id,
                            decision.topic,
                            ",".join(signals),
                        )
                    elif not self._alert_topic_ignored(source.chat_id, decision.topic):
                        await self._send_alert(source, text, decision, event)
            await self._notify_topic_subscriptions(source, text, event, message_time, now)
        except Exception:
            log.exception("Event alert analysis failed for chat id=%s", source.chat_id)

    def _is_duplicate_alert(
        self, chat_id: int, decision: EventDecision, now: dt.datetime
    ) -> bool:
        topic = _alert_topic_fingerprint(decision.topic)
        if not topic:
            return True
        previous = self._alert_last_sent.get((chat_id, topic))
        if previous is None:
            return False
        if now - previous.sent_at < ALERT_TOPIC_COOLDOWN:
            return True
        if not decision.is_update:
            return True
        return _alert_detail_fingerprint(decision.new_information) == _alert_detail_fingerprint(
            previous.new_information
        )

    async def _send_alert(
        self, source: SourceChat, text: str, decision: EventDecision, event: Any
    ) -> None:
        link = getattr(getattr(event, "message", None), "id", None)
        if link and source.username:
            link_text = f"\nhttps://t.me/{source.username.lstrip('@')}/{link}"
        else:
            link_text = ""
        encoded = _encode_alert_feedback(source.chat_id, decision.topic)
        await self._send_bot_message(
            self.settings.summary_target,
            (
                f"重大事件提醒 [{_alert_priority_label(decision.priority)}]：{source.name}\n"
                f"主题：{decision.topic}\n"
                f"原因：{decision.reason}\n"
                f"新增信息：{decision.new_information}\n"
                f"原消息：{text[:1200]}{link_text}"
            ),
            buttons=[
                [
                    Button.inline("重要", data=f"af:important:{encoded}".encode()),
                    Button.inline("忽略此主题", data=f"af:ignore:{encoded}".encode()),
                ]
            ],
            link_preview=False,
        )
        topic = _alert_topic_fingerprint(decision.topic)
        self._alert_last_sent[(source.chat_id, topic)] = AlertRecord(
            dt.datetime.now(dt.timezone.utc), decision.new_information
        )

    async def _notify_topic_subscriptions(
        self, source: SourceChat, text: str, event: Any, message_time: dt.datetime, now: dt.datetime
    ) -> None:
        subscriptions = self._topic_subscriptions()
        matched = [item for item in subscriptions if int(item["chat_id"]) == source.chat_id and str(item["keyword"]).casefold() in text.casefold()]
        if not matched:
            return
        changed = False
        for item in matched:
            last = _state_datetime(item.get("last_sent"), dt.timezone.utc)
            if last is not None and now - last < TOPIC_SUBSCRIPTION_COOLDOWN:
                continue
            context = _redact_messages(self.archive.recent((source.chat_id,), ALERT_CONTEXT_MESSAGES))
            message_id = getattr(getattr(event, "message", None), "id", None)
            payload = {
                "chat_id": source.chat_id,
                "message_id": message_id,
                "source_name": source.name,
                "source_username": source.username,
                "text": text[:MAX_CHECKIN_TEXT_LENGTH],
                "keyword": str(item["keyword"]),
                "message_time": message_time.isoformat(),
            }
            job_key = f"topic:{source.chat_id}:{message_id}:{item['keyword']}" if message_id else None
            decision = await self._run_ai_with_persistence(
                "topic",
                payload,
                lambda: self.llm.detect_event(source.name, _redact_for_llm(text), context, message_time, now),
                job_key=job_key,
            )
            if decision is None:
                continue
            if not decision.alert or self._alert_topic_ignored(source.chat_id, decision.topic):
                continue
            item["last_sent"] = now.isoformat()
            changed = True
            link = getattr(getattr(event, "message", None), "id", None)
            link_text = f"\nhttps://t.me/{source.username.lstrip('@')}/{link}" if link and source.username else ""
            await self._send_bot_message(
                self.settings.summary_target,
                f"话题订阅提醒：{source.name}\n关键词：{item['keyword']}\n{decision.new_information}\n原消息：{text[:1000]}{link_text}",
                link_preview=False,
            )
        if changed:
            self._save_topic_subscriptions(subscriptions)

    async def _run_due_checkins(self, now: dt.datetime) -> None:
        today = now.date().isoformat()
        configs = self._checkin_configs()
        for chat_id, config in configs.items():
            if not config.enabled or config.last_success_day == today:
                continue
            scheduled_for = self._scheduled_checkin_at(chat_id, now, config, configs)
            if now < scheduled_for:
                continue
            attempt_count = config.attempt_count if config.attempt_day == today else 0
            retry_at = _state_datetime(config.retry_at, now.tzinfo) if config.attempt_day == today else None
            if attempt_count >= CHECKIN_MAX_ATTEMPTS or (retry_at is not None and now < retry_at):
                continue
            attempt = attempt_count + 1
            configs[chat_id] = _replace_checkin(
                config,
                attempt_day=today,
                attempt_count=attempt,
                retry_at="",
            )
            self._save_checkin_configs(configs)
            try:
                await self._send_checkin(chat_id, mark_today=True)
                configs = self._checkin_configs()
            except Exception:
                log.exception("Scheduled check-in failed for chat id=%s", chat_id)
                configs = self._checkin_configs()
                latest = configs.get(chat_id)
                if latest is not None:
                    configs[chat_id] = _replace_checkin(
                        latest,
                        attempt_day=today,
                        attempt_count=attempt,
                        retry_at=(now + _digest_retry_delay(attempt)).isoformat(),
                    )
                    self._save_checkin_configs(configs)
                    if attempt >= CHECKIN_MAX_ATTEMPTS:
                        await self._notify_checkin_failure(chat_id, latest.last_detail or "达到最大重试次数")
            else:
                latest = configs.get(chat_id)
                if latest is not None and latest.last_status == "sent_unverified":
                    await self._notify_checkin_unverified(chat_id, latest)

    def _scheduled_checkin_at(
        self,
        chat_id: int,
        now: dt.datetime,
        config: CheckinConfig,
        configs: dict[int, CheckinConfig],
    ) -> dt.datetime:
        zone = ZoneInfo(self.settings.timezone)
        base = dt.datetime.combine(
            now.date(), dt.time(config.hour, config.minute), tzinfo=zone
        )
        scheduled_for = _state_datetime(config.scheduled_for, zone)
        if scheduled_for is not None and scheduled_for.date() == now.date() and scheduled_for >= base:
            return scheduled_for
        if now > base + dt.timedelta(milliseconds=CHECKIN_OFFSET_MAX_MS):
            base += dt.timedelta(days=1)
        scheduled_for = base + dt.timedelta(
            milliseconds=random.randint(CHECKIN_OFFSET_MIN_MS, CHECKIN_OFFSET_MAX_MS)
        )
        configs[chat_id] = _replace_checkin(config, scheduled_for=scheduled_for.isoformat())
        self._save_checkin_configs(configs)
        return scheduled_for

    def _next_checkin_delay(self, now: dt.datetime) -> float:
        zone = ZoneInfo(self.settings.timezone)
        today = now.date().isoformat()
        delays: list[float] = []
        for config in self._checkin_configs().values():
            if not config.enabled or config.last_success_day == today:
                continue
            base = dt.datetime.combine(
                now.date(), dt.time(config.hour, config.minute), tzinfo=zone
            )
            if now < base:
                delays.append((base - now).total_seconds())
                continue
            scheduled_for = _state_datetime(config.scheduled_for, zone)
            if scheduled_for is None:
                delays.append(30.0)
                continue
            if scheduled_for.date() != now.date():
                continue
            if now < scheduled_for:
                delays.append((scheduled_for - now).total_seconds())
        return min(30.0, *delays) if delays else 30.0

    def _next_checkin_status(self, now: dt.datetime) -> str:
        zone = ZoneInfo(self.settings.timezone)
        today = now.date().isoformat()
        candidates: list[tuple[dt.datetime, int]] = []
        pending = False
        for chat_id, config in self._checkin_configs().items():
            if not config.enabled or config.last_success_day == today:
                continue
            pending = True
            base = dt.datetime.combine(now.date(), dt.time(config.hour, config.minute), tzinfo=zone)
            scheduled = _state_datetime(config.scheduled_for, zone)
            if scheduled is not None and scheduled.date() == now.date():
                candidates.append((max(scheduled, now), chat_id))
            elif now < base:
                candidates.append((base, chat_id))
        if candidates:
            scheduled, chat_id = min(candidates)
            if scheduled <= now:
                return f"{self._checkin_label(chat_id)}，即将执行"
            minutes = max(1, int((scheduled - now).total_seconds() // 60))
            return f"{self._checkin_label(chat_id)}，约 {minutes} 分钟后"
        return "待明日" if pending else "今日已完成"

    async def _set_content_override(self, chat_id: int, value: str) -> None:
        async with self._content_lock:
            overrides, _ = self._content_state()
            overrides[chat_id] = value
            self.archive.set_state(
                CONTENT_OVERRIDES_STATE,
                json.dumps({str(key): item for key, item in sorted(overrides.items())}),
            )

    async def _classify_sources(
        self, sources: Sequence[SourceChat], force: bool = False
    ) -> None:
        if not self._ai_enabled():
            return
        today = dt.datetime.now(ZoneInfo(self.settings.timezone)).date()
        _, classifications = self._content_state()
        candidates = [
            source
            for source in sources
            if force or not _classification_is_current(classifications.get(source.chat_id), today)
        ]
        if not candidates:
            return

        async def classify(source: SourceChat) -> tuple[int, str]:
            messages = limit_summary_messages(
                self.archive.recent((source.chat_id,), CONTENT_CLASSIFICATION_MESSAGES),
                CONTENT_CLASSIFICATION_MAX_CHARS,
            )
            if not messages:
                return source.chat_id, "uncertain"
            payload = {"chat_id": source.chat_id, "source_name": source.name}
            category = await self._run_ai_with_persistence(
                "content",
                payload,
                lambda: self.llm.classify_content(_redact_messages(messages)),
                job_key=f"content:{source.chat_id}",
            )
            if category is None:
                raise RuntimeError("content classification queued for retry")
            return source.chat_id, category

        results = await asyncio.gather(
            *(classify(source) for source in candidates), return_exceptions=True
        )
        updates: dict[int, str] = {}
        for source, result in zip(candidates, results, strict=True):
            if isinstance(result, Exception):
                log.warning("Content classification failed for chat id=%s", source.chat_id)
                continue
            chat_id, category = result
            updates[chat_id] = category if category in CONTENT_CATEGORIES else "uncertain"
        if not updates:
            return
        async with self._content_lock:
            _, latest = self._content_state()
            latest.update({chat_id: (category, today) for chat_id, category in updates.items()})
            self.archive.set_state(
                CONTENT_CLASSIFICATIONS_STATE,
                json.dumps(
                    {
                        str(chat_id): {"category": category, "checked_on": checked_on.isoformat()}
                        for chat_id, (category, checked_on) in sorted(latest.items())
                    }
                ),
            )
        log.info(
            "Content classification stored groups=%d adult=%d general=%d uncertain=%d",
            len(updates),
            sum(category == "adult" for category in updates.values()),
            sum(category == "general" for category in updates.values()),
            sum(category == "uncertain" for category in updates.values()),
        )

    async def _summary_source_ids(self) -> tuple[int, ...]:
        if self._ai_enabled():
            await self._classify_sources(tuple(self.sources.values()))
        overrides, classifications = self._content_state()
        return tuple(
            source.chat_id
            for source in self.sources.values()
            if not _summary_excluded(source.chat_id, overrides, classifications)
        )

    async def _scheduler(self) -> None:
        zone = ZoneInfo(self.settings.timezone)
        while True:
            now = dt.datetime.now(zone)
            await self._run_due_checkins(now)
            await self._retry_deferred_checkin_suggestions(now)
            await self._retry_ai_jobs(now)
            await self._maybe_send_checkin_report(now)
            day_key = now.date().isoformat()
            attempt_day = self.archive.get_state("digest_attempt_day")
            if attempt_day != day_key:
                self.archive.set_state("digest_attempt_day", day_key)
                self.archive.set_state("digest_attempt_count", "0")
                self.archive.set_state("digest_retry_at", "")
            hour, minute = self._digest_schedule()
            due = (now.hour, now.minute) >= (hour, minute)
            attempts = _state_int(self.archive.get_state("digest_attempt_count"))
            retry_at = _state_datetime(self.archive.get_state("digest_retry_at"), zone)
            retry_ready = retry_at is None or now >= retry_at
            if (
                self._ai_enabled()
                and
                due
                and self._digest_enabled()
                and self.sources
                and self.archive.get_state("last_digest_day") != day_key
                and attempts < self.settings.summary_max_attempts
                and retry_ready
            ):
                attempt = attempts + 1
                self.archive.set_state("digest_attempt_count", str(attempt))
                try:
                    await self._send_digest_with_mode(self.settings.summary_target, advance_cursors=True)
                    self.archive.set_state("last_digest_day", day_key)
                    self.archive.set_state("digest_retry_at", "")
                    self.archive.prune(self.settings.retention_days)
                except Exception as exc:
                    log.exception("Scheduled digest failed")
                    self._enqueue_ai_retry_job(
                        "digest",
                        {"day": day_key, "target": self.settings.summary_target},
                        exc,
                        retry_count=attempt,
                        job_key=f"digest:{day_key}",
                    )
                    self.archive.set_state(
                        "digest_retry_at",
                        (now + _digest_retry_delay(attempt)).isoformat(),
                    )
            await asyncio.sleep(max(0.05, self._next_checkin_delay(now)))

    async def _maybe_send_checkin_report(self, now: dt.datetime) -> None:
        if self.archive.get_state(CHECKIN_REPORT_ENABLED_STATE) == "0":
            return
        day = now.date().isoformat()
        if self.archive.get_state(CHECKIN_REPORT_STATE) == day:
            return
        configs = self._checkin_configs()
        enabled = {chat_id: config for chat_id, config in configs.items() if config.enabled}
        if not enabled:
            return
        zone = ZoneInfo(self.settings.timezone)
        for config in enabled.values():
            base = dt.datetime.combine(now.date(), dt.time(config.hour, config.minute), tzinfo=zone)
            if now < base:
                return
            if config.last_success_day == day:
                continue
            scheduled = _state_datetime(config.scheduled_for, zone)
            if scheduled is None or scheduled > now:
                return
            attempts = config.attempt_count if config.attempt_day == day else 0
            if attempts < CHECKIN_MAX_ATTEMPTS:
                return
        lines = [f"签到日报（{day}）"]
        for chat_id, config in sorted(enabled.items(), key=lambda item: self._checkin_label(item[0])):
            detail = f"：{config.last_detail}" if config.last_detail else ""
            lines.append(f"- {self._checkin_label(chat_id)}：{config.last_status or '未执行'}{detail}")
        await self._send_bot_message(self.settings.summary_target, "\n".join(lines), link_preview=False)
        self.archive.set_state(CHECKIN_REPORT_STATE, day)

    async def _send_digest(self, target: int | str) -> None:
        await self._send_digest_with_mode(target, advance_cursors=False)

    async def _send_digest_with_mode(self, target: int | str, *, advance_cursors: bool) -> None:
        if not self._ai_enabled():
            log.info("Skipping digest because AI is disabled")
            return
        async with self._digest_lock:
            now = dt.datetime.now(dt.timezone.utc)
            source_ids = await self._summary_source_ids()
            cursors = self._digest_cursors()
            records: dict[tuple[int, int], StoredMessage] = {}
            for chat_id in source_ids:
                cursor = cursors.get(str(chat_id))
                start = _state_datetime(cursor, dt.timezone.utc) if cursor else None
                if start is None:
                    start = now - dt.timedelta(hours=24)
                else:
                    # Small overlap preserves context for an ongoing topic without
                    # turning the digest back into a full-history report.
                    start -= dt.timedelta(hours=2)
                for item in self.archive.range((chat_id,), start, now, self.settings.summary_max_messages):
                    records[(item.chat_id, item.message_id)] = item
            messages = sorted(records.values(), key=lambda item: item.sent_at)
            messages = messages[-self.settings.summary_max_messages :]
            messages = limit_summary_messages(
                _redact_messages(messages), self.settings.summary_max_chars
            )
            log.info(
                "Digest preparation sources=%d messages=%d advance_cursors=%s",
                len(source_ids),
                len(messages),
                advance_cursors,
            )
            if not messages:
                await self._send_bot_message(target, "过去 24 小时没有可参与摘要的归档消息。")
                if advance_cursors:
                    self._set_digest_cursors(source_ids, now)
                return
            now = dt.datetime.now(ZoneInfo(self.settings.timezone))
            digest = await self.llm.daily_digest(messages, now.date(), as_of=now)
            await _send_long(self.bot, digest, target=target)
            log.info("Digest delivered messages=%d digest_chars=%d", len(messages), len(digest))
            if advance_cursors:
                self._set_digest_cursors(source_ids, dt.datetime.now(dt.timezone.utc))

    def _digest_cursors(self) -> dict[str, str]:
        try:
            raw = json.loads(self.archive.get_state(DIGEST_CURSORS_STATE) or "{}")
        except json.JSONDecodeError:
            return {}
        return raw if isinstance(raw, dict) else {}

    def _set_digest_cursors(self, chat_ids: Sequence[int], value: dt.datetime) -> None:
        cursors = self._digest_cursors()
        stamp = value.astimezone(dt.timezone.utc).isoformat()
        for chat_id in chat_ids:
            cursors[str(chat_id)] = stamp
        self.archive.set_state(DIGEST_CURSORS_STATE, json.dumps(cursors, ensure_ascii=False))

    async def _set_bot_commands(self) -> None:
        if hasattr(self, "archive") and self._language() is None:
            commands = [
                types.BotCommand(command="help", description="Choose language / 选择语言"),
            ]
        else:
            commands = [
                types.BotCommand(command="groups", description=self._text("选择要归档的群组")),
                types.BotCommand(command="recent", description=self._text("读取指定群组的最近消息")),
                types.BotCommand(command="ask", description=self._text("查询群聊历史")),
                types.BotCommand(command="summary", description=self._text("生成过去 24 小时摘要")),
                types.BotCommand(command="content", description=self._text("管理成人内容摘要排除")),
                types.BotCommand(command="checkin", description=self._text("管理自动签到")),
                types.BotCommand(command="alerts", description=self._text("配置重大事件提醒")),
                types.BotCommand(command="topics", description=self._text("管理关键词话题订阅")),
                types.BotCommand(command="refresh", description=self._text("刷新群组和机器人列表")),
                types.BotCommand(command="backup", description=self._text("导出消息数据库备份")),
                types.BotCommand(command="settings", description=self._text("设置每日推送")),
                types.BotCommand(command="status", description=self._text("查看归档状态")),
                types.BotCommand(command="retry", description=self._text("手动重试签到识别")),
                types.BotCommand(command="help", description=self._text("查看帮助")),
            ]
        await self.bot(
            functions.bots.SetBotCommandsRequest(
                scope=types.BotCommandScopeDefault(),
                # An empty language code is Telegram's universal command menu.
                # Restricting this to "en" hides it for Chinese-language clients.
                lang_code="",
                commands=commands,
            )
        )


async def _send_long(event_or_client: Any, text: str, target: int | str | None = None) -> None:
    for chunk in split_message(text):
        if target is None:
            await event_or_client.reply(chunk, link_preview=False)
        else:
            await event_or_client.send_message(target, chunk, link_preview=False)


def split_message(text: str, limit: int = 3800) -> list[str]:
    text = text.strip()
    if len(text) <= limit:
        return [text]
    chunks: list[str] = []
    remaining = text
    while remaining:
        boundary = remaining.rfind("\n", 0, limit)
        if boundary < limit // 2:
            boundary = limit
        chunks.append(remaining[:boundary].strip())
        remaining = remaining[boundary:].strip()
    return [chunk for chunk in chunks if chunk]


class _LocalizedEvent:
    """Proxy Telegram events so every interactive response uses one language."""

    def __init__(self, event: Any, language: str):
        self._event = event
        self._language = language

    def __getattr__(self, name: str) -> Any:
        return getattr(self._event, name)

    async def reply(self, text: str = "", **kwargs: Any) -> Any:
        if "buttons" in kwargs:
            kwargs["buttons"] = _localize_buttons(kwargs["buttons"], self._language)
        return await self._event.reply(_localize_text(text, self._language), **kwargs)

    async def edit(self, text: str = "", **kwargs: Any) -> Any:
        if "buttons" in kwargs:
            kwargs["buttons"] = _localize_buttons(kwargs["buttons"], self._language)
        return await self._event.edit(_localize_text(text, self._language), **kwargs)

    async def answer(self, text: str = "", **kwargs: Any) -> Any:
        return await self._event.answer(_localize_text(text, self._language), **kwargs)


def _localize_buttons(buttons: Any, language: str | None) -> Any:
    if not buttons or language != "en":
        return buttons
    return [
        [
            Button.inline(
                _localize_text(getattr(button, "text", ""), language),
                data=getattr(button, "data", b""),
            )
            for button in row
        ]
        for row in buttons
    ]


def _source_ids_from_state(value: str | None) -> tuple[int, ...]:
    if not value:
        return ()
    try:
        raw_ids = json.loads(value)
    except json.JSONDecodeError:
        return ()
    if not isinstance(raw_ids, list):
        return ()
    ids: list[int] = []
    for raw_id in raw_ids:
        try:
            chat_id = int(raw_id)
        except (TypeError, ValueError):
            continue
        if chat_id not in ids:
            ids.append(chat_id)
    return tuple(ids[:MAX_SELECTED_SOURCES])


def _checkin_configs_from_state(value: str | None) -> dict[int, CheckinConfig]:
    try:
        raw = json.loads(value or "{}")
    except json.JSONDecodeError:
        return {}
    if not isinstance(raw, dict):
        return {}
    configs: dict[int, CheckinConfig] = {}
    for raw_id, raw_config in raw.items():
        try:
            chat_id = int(raw_id)
        except (TypeError, ValueError):
            continue
        if not isinstance(raw_config, dict):
            continue
        text = raw_config.get("text", DEFAULT_CHECKIN_TEXT)
        if not isinstance(text, str):
            continue
        text = text.strip()
        if not 1 <= len(text) <= MAX_CHECKIN_TEXT_LENGTH:
            continue
        hour = raw_config.get("hour", DEFAULT_CHECKIN_HOUR)
        minute = raw_config.get("minute", DEFAULT_CHECKIN_MINUTE)
        if not isinstance(hour, int) or not isinstance(minute, int):
            continue
        if not 0 <= hour <= 23 or not 0 <= minute <= 59:
            continue
        attempt_count = raw_config.get("attempt_count", 0)
        if not isinstance(attempt_count, int) or not 0 <= attempt_count <= CHECKIN_MAX_ATTEMPTS:
            attempt_count = 0
        topic_id = raw_config.get("topic_id")
        if topic_id is not None:
            try:
                topic_id = int(topic_id)
            except (TypeError, ValueError):
                topic_id = None
            if topic_id is not None and topic_id <= 0:
                topic_id = None
        history = _checkin_history_from_state(raw_config.get("history"))
        configs[chat_id] = CheckinConfig(
            enabled=bool(raw_config.get("enabled", True)),
            text=text,
            hour=hour,
            minute=minute,
            last_success_day=_safe_day(raw_config.get("last_success_day")),
            attempt_day=_safe_day(raw_config.get("attempt_day")),
            attempt_count=attempt_count,
            retry_at=_safe_datetime(raw_config.get("retry_at")),
            scheduled_for=_safe_datetime(raw_config.get("scheduled_for")),
            topic_id=topic_id,
            last_status=str(raw_config.get("last_status", ""))[:40],
            last_detail=str(raw_config.get("last_detail", ""))[:300],
            failure_streak=(
                int(raw_config.get("failure_streak", 0))
                if isinstance(raw_config.get("failure_streak", 0), int)
                and 0 <= int(raw_config.get("failure_streak", 0)) <= 365
                else 0
            ),
            unverified_streak=(
                int(raw_config.get("unverified_streak", 0))
                if isinstance(raw_config.get("unverified_streak", 0), int)
                and 0 <= int(raw_config.get("unverified_streak", 0)) <= 365
                else 0
            ),
            history=history,
        )
        if len(configs) >= MAX_CHECKIN_TARGETS:
            break
    return configs


def _checkin_config_to_json(config: CheckinConfig) -> dict[str, str | int | bool]:
    return {
        "enabled": config.enabled,
        "text": config.text,
        "hour": config.hour,
        "minute": config.minute,
        "last_success_day": config.last_success_day,
        "attempt_day": config.attempt_day,
        "attempt_count": config.attempt_count,
        "retry_at": config.retry_at,
        "scheduled_for": config.scheduled_for,
        "topic_id": config.topic_id,
        "last_status": config.last_status,
        "last_detail": config.last_detail,
        "failure_streak": config.failure_streak,
        "unverified_streak": config.unverified_streak,
        "history": [
            {"day": record.day, "at": record.at, "status": record.status, "detail": record.detail}
            for record in config.history[-CHECKIN_HISTORY_LIMIT:]
        ],
    }


def _replace_checkin(config: CheckinConfig, **changes: Any) -> CheckinConfig:
    values = _checkin_config_to_json(config)
    values.update(changes)
    if isinstance(values.get("history"), list):
        values["history"] = _checkin_history_from_state(values["history"])
    return CheckinConfig(**values)


def _checkin_history_from_state(value: Any) -> tuple[CheckinRecord, ...]:
    if not isinstance(value, list):
        return ()
    records: list[CheckinRecord] = []
    for item in value[-CHECKIN_HISTORY_LIMIT:]:
        if not isinstance(item, dict):
            continue
        day = _safe_day(item.get("day"))
        if not day:
            continue
        records.append(
            CheckinRecord(
                day=day,
                at=_safe_datetime(item.get("at")),
                status=str(item.get("status", "unknown"))[:40],
                detail=str(item.get("detail", ""))[:300],
            )
        )
    return tuple(records)


def _append_checkin_record(config: CheckinConfig, status: str, detail: str, now: dt.datetime) -> CheckinConfig:
    record = CheckinRecord(
        day=now.date().isoformat(),
        at=now.isoformat(),
        status=status,
        detail=detail[:300],
    )
    history = tuple((*config.history, record)[-CHECKIN_HISTORY_LIMIT:])
    failure_streak = config.failure_streak + 1 if status in {"failed", "send_failed"} else 0
    unverified_streak = config.unverified_streak + 1 if status == "sent_unverified" else 0
    return _replace_checkin(
        config,
        last_status=status,
        last_detail=detail[:300],
        failure_streak=min(failure_streak, 365),
        unverified_streak=min(unverified_streak, 365),
        history=history,
    )


def _checkin_today_counts(
    configs: dict[int, CheckinConfig], day: str
) -> dict[str, int]:
    counts = {
        "verified": 0,
        "sent_unverified": 0,
        "failed": 0,
        "send_failed": 0,
        "pending": 0,
    }
    for config in configs.values():
        if not config.enabled:
            continue
        if config.attempt_day != day:
            counts["pending"] += 1
            continue
        status = config.last_status if config.last_status in counts else "pending"
        counts[status] += 1
    return counts


def _sync_reconcile_backoff_seconds(failure_count: int) -> float:
    exponent = max(0, failure_count - 1)
    return float(
        min(
            SYNC_RECONCILE_MAX_BACKOFF_SECONDS,
            SYNC_RECONCILE_INTERVAL_SECONDS * (2**exponent),
        )
    )


def _is_transient_sync_error(exc: Exception) -> bool:
    return type(exc).__name__ in SYNC_RECONCILE_TRANSIENT_ERROR_NAMES


def _checkin_verification_status(
    text: str,
    *,
    from_bot: bool,
    target_kind: str | None,
    direct_reply: bool = False,
) -> str | None:
    """Classify a likely check-in response without trusting ordinary group members."""
    normalized = re.sub(r"\s+", " ", text.casefold()).strip()
    if not normalized:
        return None
    if any(keyword.casefold() in normalized for keyword in CHECKIN_FAILURE_KEYWORDS):
        return "failed"

    # A bot target is already the direct recipient. For group targets, only a
    # message authored by a Telegram bot is trusted as the automated response.
    # A direct reply to our just-sent message is strong evidence even when
    # Telethon has not resolved the sender entity yet. Ordinary group replies
    # remain untrusted unless authored by a Telegram bot.
    trusted_sender = from_bot or target_kind == "bot" or direct_reply
    if not trusted_sender:
        return None
    command = bool(re.search(r"(?<![a-z0-9_])/(?:qd|checkin)(?![a-z0-9_])", normalized))
    explicit_success = any(keyword.casefold() in normalized for keyword in CHECKIN_SUCCESS_KEYWORDS)
    # Some bots omit the word "签到" and only report the resulting reward.
    reward_confirmation = bool(
        re.search(
            r"(?:恭喜|成功|完成|已领取|已获得|奖励|积分|金币|经验|排名).{0,24}(?:\d+\s*(?:分|积分|金币|经验|点)?|奖励|排名|连续|签到|打卡)",
            normalized,
        )
        or re.search(r"(?:获得|领取).{0,16}(?:\d+|奖励|积分|金币|经验)", normalized)
    )
    plain_checkin = "签到" in normalized and not any(
        marker in normalized for marker in ("请发送", "请输入", "回复", "输入")
    )
    if command or explicit_success or reward_confirmation or plain_checkin:
        return "verified"
    return None


def _checkin_bot_username(text: str) -> str | None:
    """Extract the explicit Bot username from a group check-in command."""
    match = re.search(r"@([a-z][a-z0-9_]{4,31})", text, flags=re.IGNORECASE)
    return f"@{match.group(1)}" if match is not None else None


def _event_message_time(event: Any) -> dt.datetime:
    value = getattr(getattr(event, "message", None), "date", None)
    if not isinstance(value, dt.datetime):
        return dt.datetime.now(dt.timezone.utc)
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.timezone.utc)
    return value.astimezone(dt.timezone.utc)


def _alert_topic_fingerprint(topic: str) -> str:
    normalized = re.sub(r"[^\w\u3400-\u9fff]+", " ", topic.casefold(), flags=re.UNICODE)
    return " ".join(normalized.split())[:100]


def _alert_detail_fingerprint(value: str) -> str:
    normalized = re.sub(r"\s+", " ", value.casefold()).strip()
    return normalized[:500]


def _alert_priority_label(priority: str) -> str:
    return {"critical": "紧急", "high": "重要"}.get(priority, "重要")


def _is_checkin_suggestion_candidate(text: str) -> bool:
    normalized = " ".join(text.casefold().split())
    if not normalized or any(
        marker in normalized
        for marker in (
            "签到成功",
            "已签到",
            "签到完成",
            "签到失败",
            "怎么签到",
            "如何签到",
            "签到教程",
            "签到规则",
        )
    ):
        return False
    if CHECKIN_COMMAND_PATTERN.search(normalized):
        return True
    has_bot_mention = bool(re.search(r"@[a-z][a-z0-9_]{4,}", normalized, re.IGNORECASE))
    return has_bot_mention and any(word in normalized for word in ("签到", "打卡"))


def _is_literal_checkin_proposal(proposed_text: str, source_text: str) -> bool:
    proposal = " ".join(proposed_text.split())
    source = " ".join(source_text.split())
    if not proposal or len(proposal) > MAX_CHECKIN_TEXT_LENGTH:
        return False
    return proposal.casefold() in source.casefold()


def _checkin_suggestion_retry_delay(attempt: int) -> int:
    """Return a bounded delay so an unavailable provider cannot cause a busy loop."""
    return min(
        CHECKIN_SUGGESTION_RETRY_MAX_SECONDS,
        CHECKIN_SUGGESTION_RETRY_INITIAL_SECONDS * (2 ** min(max(attempt, 0), 10)),
    )


def _checkin_status_available(payload: Any, models: Sequence[str]) -> bool | None:
    """Parse status.input.im without treating unknown/malformed data as an outage."""
    if not isinstance(payload, dict):
        return None
    generated_at = payload.get("generated_at")
    if not isinstance(generated_at, (int, float)):
        return None
    age = dt.datetime.now(dt.timezone.utc).timestamp() - generated_at
    if age < -300 or age > CHECKIN_SUGGESTION_STATUS_MAX_AGE_SECONDS:
        return None
    services = payload.get("services") if isinstance(payload, dict) else None
    if not isinstance(services, list):
        return None
    by_model = {
        str(item.get("model")): item
        for item in services
        if isinstance(item, dict) and item.get("model")
    }
    known = [by_model[model] for model in models if model in by_model]
    if not known:
        return None
    return any(
        isinstance(item.get("last"), dict) and item["last"].get("ok") is True
        for item in known
    )


def _checkin_suggestion_expired(
    source_time: dt.datetime, *, max_age: dt.timedelta = CHECKIN_SUGGESTION_MAX_AGE
) -> bool:
    now = dt.datetime.now(dt.timezone.utc)
    timestamp = source_time
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=dt.timezone.utc)
    else:
        timestamp = timestamp.astimezone(dt.timezone.utc)
    return now - timestamp > max_age


def _next_checkin_suggestion_midnight(now: dt.datetime) -> dt.datetime:
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    return dt.datetime.combine(now.date() + dt.timedelta(days=1), dt.time.min, tzinfo=now.tzinfo)


def _is_deferred_checkin_ai_error(exc: Exception) -> bool:
    return getattr(exc, "status_code", None) == 404


def _is_retryable_checkin_ai_error(exc: Exception) -> bool:
    """Retry only transient provider failures; auth and malformed responses fail closed."""
    status_code = getattr(exc, "status_code", None)
    if isinstance(status_code, int):
        return status_code in {408, 409, 425, 429} or status_code >= 500
    name = type(exc).__name__.lower()
    return any(
        marker in name
        for marker in ("connection", "timeout", "temporarilyunavailable", "ratelimit")
    )


def _telegram_message_link(chat_id: int, username: str | None, message_id: int) -> str | None:
    if username:
        return f"https://t.me/{username.lstrip('@')}/{message_id}"
    raw = str(abs(chat_id))
    if raw.startswith("100"):
        return f"https://t.me/c/{raw[3:]}/{message_id}"
    return None


def _parse_alert_keywords(value: Any) -> tuple[str, ...]:
    if isinstance(value, str):
        values = re.split(r"[,，\n]", value)
    elif isinstance(value, (list, tuple)):
        values = value
    else:
        return ()
    result: list[str] = []
    for item in values:
        text = " ".join(str(item).split())[:40]
        if text.startswith("/"):
            continue
        if text and text.casefold() not in {value.casefold() for value in result}:
            result.append(text)
    return tuple(result[:20])


def _matching_alert_signals(text: str, keywords: Sequence[str]) -> tuple[str, ...]:
    matches: list[str] = []
    for signal in (*keywords, *ALERT_EVENT_HINTS):
        normalized = signal.casefold()
        if normalized in text and normalized not in {item.casefold() for item in matches}:
            matches.append(signal)
    return tuple(matches)


def _is_alert_candidate(text: str, signals: Sequence[str]) -> bool:
    normalized = " ".join(text.casefold().split())
    if not signals or normalized.endswith(("?", "？")):
        return False
    return not any(marker in normalized for marker in ALERT_NOISE_MARKERS)


def _checkin_suggestion_text(value: str | None, chat_id: int) -> str:
    try:
        raw = json.loads(value or "{}")
    except json.JSONDecodeError:
        return DEFAULT_CHECKIN_TEXT
    if not isinstance(raw, dict):
        return DEFAULT_CHECKIN_TEXT
    item = raw.get(str(chat_id), {})
    if not isinstance(item, dict):
        return DEFAULT_CHECKIN_TEXT
    text = str(item.get("text", "")).strip()
    return text[:MAX_CHECKIN_TEXT_LENGTH] or DEFAULT_CHECKIN_TEXT


def _safe_day(value: Any) -> str:
    try:
        return dt.date.fromisoformat(str(value)).isoformat()
    except (TypeError, ValueError):
        return ""


def _safe_datetime(value: Any) -> str:
    try:
        return dt.datetime.fromisoformat(str(value)).isoformat()
    except (TypeError, ValueError):
        return ""


def _safe_error(exc: Exception) -> str:
    text = " ".join(str(exc).split())
    return text[:300] or type(exc).__name__


_SENSITIVE_PATTERNS = (
    (re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\b\d{6,12}:[A-Za-z0-9_-]{20,}\b"), "[REDACTED_BOT_TOKEN]"),
    (re.compile(r"\b[A-Fa-f0-9]{32}\b"), "[REDACTED_HASH]"),
    (re.compile(r"\b[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}\b"), "[REDACTED_EMAIL]"),
    (re.compile(r"(?<!\d)(?:\+?\d[\d -]{7,}\d)(?!\d)"), "[REDACTED_PHONE]"),
    (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"), "[REDACTED_IP]"),
)


def _redact_for_llm(value: str) -> str:
    redacted = value
    for pattern, replacement in _SENSITIVE_PATTERNS:
        redacted = pattern.sub(replacement, redacted)
    return redacted


def _redact_messages(messages: Sequence[StoredMessage]) -> list[StoredMessage]:
    return [
        StoredMessage(
            chat_id=item.chat_id,
            message_id=item.message_id,
            chat_name=_redact_for_llm(item.chat_name),
            chat_username=item.chat_username,
            sender_id=item.sender_id,
            sender_name=_redact_for_llm(item.sender_name),
            sent_at=item.sent_at,
            text=_redact_for_llm(item.text),
            reply_to_id=item.reply_to_id,
        )
        for item in messages
    ]


def _encode_alert_feedback(chat_id: int, topic: str) -> str:
    value = f"{chat_id}|{_alert_topic_fingerprint(topic)}".encode()
    return base64.urlsafe_b64encode(value).decode().rstrip("=")


def _decode_alert_feedback(value: str) -> tuple[int, str]:
    padded = value + "=" * (-len(value) % 4)
    raw = base64.urlsafe_b64decode(padded.encode()).decode()
    chat_id, topic = raw.split("|", 1)
    return int(chat_id), topic[:100]


CONTENT_STATUS_LABELS = {
    "manual_adult": "成人(手动)",
    "auto_adult": "成人(自动)",
    "manual_include": "参与(手动)",
    "general": "普通",
    "unknown": "待分析",
}


def _content_overrides_from_state(value: str | None) -> dict[int, str]:
    try:
        raw = json.loads(value or "{}")
    except json.JSONDecodeError:
        return {}
    if not isinstance(raw, dict):
        return {}
    overrides: dict[int, str] = {}
    for raw_id, raw_value in raw.items():
        try:
            chat_id = int(raw_id)
        except (TypeError, ValueError):
            continue
        value = str(raw_value).strip().lower()
        if value in {"adult", "include"}:
            overrides[chat_id] = value
    return overrides


def _content_classifications_from_state(
    value: str | None,
) -> dict[int, tuple[str, dt.date]]:
    try:
        raw = json.loads(value or "{}")
    except json.JSONDecodeError:
        return {}
    if not isinstance(raw, dict):
        return {}
    classifications: dict[int, tuple[str, dt.date]] = {}
    for raw_id, raw_item in raw.items():
        try:
            chat_id = int(raw_id)
            category = str(raw_item["category"]).strip().lower()
            checked_on = dt.date.fromisoformat(str(raw_item["checked_on"]))
        except (KeyError, TypeError, ValueError):
            continue
        if category in CONTENT_CATEGORIES:
            classifications[chat_id] = category, checked_on
    return classifications


def _classification_is_current(
    value: tuple[str, dt.date] | None, today: dt.date
) -> bool:
    return value is not None and 0 <= (today - value[1]).days < CONTENT_CLASSIFICATION_TTL_DAYS


def _content_status(
    chat_id: int,
    overrides: dict[int, str],
    classifications: dict[int, tuple[str, dt.date]],
) -> str:
    override = overrides.get(chat_id)
    if override == "adult":
        return "manual_adult"
    if override == "include":
        return "manual_include"
    category = classifications.get(chat_id, ("uncertain", dt.date.min))[0]
    return "auto_adult" if category == "adult" else category if category == "general" else "unknown"


def _summary_excluded(
    chat_id: int,
    overrides: dict[int, str],
    classifications: dict[int, tuple[str, dt.date]],
) -> bool:
    return _content_status(chat_id, overrides, classifications) in {
        "manual_adult",
        "auto_adult",
    }


def _recent_count(value: str | None) -> int | None:
    if value is None or not value.strip():
        return DEFAULT_RECENT_MESSAGES
    try:
        count = int(value.strip())
    except ValueError:
        return None
    return count if 1 <= count <= MAX_RECENT_MESSAGES else None


def _short_name(value: str, limit: int = 48) -> str:
    value = " ".join(value.split()) or "未命名群组"
    return value if len(value) <= limit else value[: limit - 1] + "..."


def _render_recent_messages(
    source_name: str, records: Sequence[tuple[dt.datetime, str, str]]
) -> str:
    if not records:
        return f"{source_name} 最近没有可读取的文字消息。"
    lines = [f"{source_name} 最近消息："]
    for sent_at, sender, text in records:
        stamp = sent_at.astimezone(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        lines.extend(("", f"{stamp} {sender}", text))
    return "\n".join(lines)


def _sender_name(sender: Any) -> str:
    if sender is None:
        return "unknown"
    title = getattr(sender, "title", None)
    if title:
        return str(title)
    parts = [getattr(sender, "first_name", None), getattr(sender, "last_name", None)]
    name = " ".join(str(part) for part in parts if part)
    return name or getattr(sender, "username", None) or str(getattr(sender, "id", "unknown"))


def _state_int(value: str | None) -> int:
    try:
        return max(0, int(value or "0"))
    except ValueError:
        return 0


def _state_int_in_range(
    value: str | None, default: int, minimum: int, maximum: int
) -> int:
    try:
        parsed = int(value) if value is not None else default
    except ValueError:
        return default
    return parsed if minimum <= parsed <= maximum else default


def _parse_schedule(value: str) -> tuple[int, int] | None:
    match = re.fullmatch(r"\s*(\d{1,2}):(\d{2})\s*", value)
    if match is None:
        return None
    hour, minute = (int(part) for part in match.groups())
    if not 0 <= hour <= 23 or not 0 <= minute <= 59:
        return None
    return hour, minute


def _state_datetime(value: str | None, zone: ZoneInfo) -> dt.datetime | None:
    if not value:
        return None
    try:
        parsed = dt.datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=zone)
    return parsed.astimezone(zone)


def _digest_retry_delay(attempt: int) -> dt.timedelta:
    return dt.timedelta(minutes=min(60, 5 * (2 ** max(0, attempt - 1))))
