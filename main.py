import os
import json
import time
import threading
import asyncio
import re
from datetime import datetime

from astrbot.api.event import MessageChain
from astrbot.api.event import filter, AstrMessageEvent
from astrbot.api.star import Context, Star, register
from astrbot.api import logger
from astrbot.api import AstrBotConfig

# 优先用 requests，AstrBot 环境一般已安装
try:
    import requests
    HAS_REQUESTS = True
except Exception:
    HAS_REQUESTS = False


@register(
    "astrbot_plugin_bilibili_livemonitor",
    "Dayanshifu",
    "bilibili/斗鱼/虎牙开播下播提醒",
    "1.2.0",
    "https://github.com/Dayanshifu/astrbot_plugin_bilibili_livemonitor"
)

class LiveMonitorPlus(Star):
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.config = config

        # 解析配置
        self.rooms = []
        ids_list = config.get('ids', [])
        names_list = config.get('names', [])

        for i in range(min(len(ids_list), len(names_list))):
            raw_id = str(ids_list[i])
            name = str(names_list[i])

            if raw_id.startswith("douyu:"):
                platform = "douyu"
                room_id = raw_id.replace("douyu:", "")
            elif raw_id.startswith("huya:"):
                platform = "huya"
                room_id = raw_id.replace("huya:", "")
            elif raw_id.startswith("bili:"):
                platform = "bili"
                room_id = raw_id.replace("bili:", "")
            else:
                platform = "bili"
                room_id = raw_id

            self.rooms.append({
                "platform": platform,
                "id": room_id,
                "name": name,
                "key": f"{platform}_{room_id}"
            })

        self.target_groups = [str(g) for g in config.get('groups', [])]
        self.check_interval = 20  # 固定 20 秒

        # 持久化 discovered UMO，避免重启后丢失
        self.data_dir = os.path.join(os.path.dirname(__file__), 'data')
        os.makedirs(self.data_dir, exist_ok=True)
        self.groups_persist_file = os.path.join(self.data_dir, 'persisted_groups.json')
        self.discovered_groups = self._load_persisted_groups()

        # 初始化状态
        self.room_status = {
            r["key"]: {
                "last_status": None,
                "live_start_time": None,
                "has_sent_notice": False,
                "anchor_name": r["name"],
                "live_url": self._get_live_url(r["platform"], r["id"])
            } for r in self.rooms
        }

        self.session = None
        if HAS_REQUESTS:
            self.session = requests.Session()
            self.session.headers.update({
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
                ),
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "zh-CN,zh;q=0.9",
            })

        # 获取 AstrBot 所在的事件循环，用于在后台线程里安全地调用 async API
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            self._loop = None

        self.running = True
        self._monitor_thread = threading.Thread(target=self.monitor_task, daemon=True)
        self._monitor_thread.start()

    def _get_live_url(self, platform: str, room_id: str) -> str:
        if platform == "bili":
            return f"https://live.bilibili.com/{room_id}"
        elif platform == "douyu":
            return f"https://www.douyu.com/{room_id}"
        elif platform == "huya":
            return f"https://www.huya.com/{room_id}"
        return ""

    def _load_persisted_groups(self) -> list:
        try:
            with open(self.groups_persist_file, 'r', encoding='utf-8') as f:
                return json.load(f)
        except Exception:
            return []

    def _save_persisted_groups(self):
        try:
            with open(self.groups_persist_file, 'w', encoding='utf-8') as f:
                json.dump(self.discovered_groups, f, ensure_ascii=False)
        except Exception as e:
            logger.warning(f"保存群组持久化数据失败: {e}")

    def _get_all_umos(self) -> list:
        """合并配置中的 UMO 和动态发现的 UMO"""
        umos = []
        for gid in self.target_groups:
            umos.append(f"aiocqhttp:GroupMessage:{gid}")
        for umo in self.discovered_groups:
            if umo not in umos:
                umos.append(umo)
        return umos

    def _send_to_all(self, msg: MessageChain):
        """从后台线程安全地发送消息到所有目标会话"""
        umos = self._get_all_umos()
        if not umos:
            logger.warning("没有配置任何推送目标，请在插件配置中设置 groups")
            return

        if hasattr(msg, "use_markdown"):
            msg.use_markdown(False)

        for umo in umos:
            try:
                parts = str(umo).split(":", 2)
                if len(parts) == 3:
                    platform_id, msg_type, session_id = parts
                    platform = self.context.get_platform_inst(platform_id)
                    if platform and hasattr(platform, "remember_session_scene"):
                        scene = "group" if "Group" in msg_type else "c2c"
                        platform.remember_session_scene(session_id, scene)

                if self._loop is not None:
                    asyncio.run_coroutine_threadsafe(
                        self.context.send_message(umo, msg),
                        self._loop
                    )
                else:
                    # 兜底：如果取不到事件循环，尝试同步调用（旧版兼容）
                    self.context.send_message(umo, msg)
                time.sleep(0.5)  # 避免批量发送过快被风控
            except Exception as e:
                logger.error(f"发送消息到 {umo} 失败: {e}")

    # --- Bilibili API ---
    def _get_bili_info(self, room_id: str):
        if not self.session:
            return None
        try:
            init_url = f"https://api.live.bilibili.com/room/v1/Room/room_init?id={room_id}"
            init_resp = self.session.get(init_url, timeout=10).json()
            if init_resp.get('code') != 0:
                return None

            info_url = f"https://api.live.bilibili.com/room/v1/Room/get_info?room_id={room_id}"
            info_resp = self.session.get(info_url, timeout=10).json()

            detail = info_resp.get('data', {})
            live_time_raw = init_resp['data'].get('live_time')
            start_time_dt = None
            if live_time_raw and isinstance(live_time_raw, (int, float)) and live_time_raw > 0:
                start_time_dt = datetime.fromtimestamp(live_time_raw)

            return {
                "is_live": init_resp['data']['live_status'] == 1,
                "title": detail.get('title', '无标题'),
                "cover": detail.get('user_cover', ''),
                "start_time": start_time_dt,
                "url": f"https://live.bilibili.com/{room_id}",
                "platform_name": "Bilibili"
            }
        except Exception as e:
            logger.error(f"B站检测异常 {room_id}: {e}")
            return None

    # --- Douyu API ---
    def _get_douyu_info(self, room_id: str):
        if not self.session:
            return None
        try:
            url = f"https://www.douyu.com/betard/{room_id}"
            resp = self.session.get(url, timeout=10).json()

            room_data = resp.get('room')
            if not room_data:
                return None

            show_status = room_data.get('show_status')
            video_loop = room_data.get('videoLoop')
            # show_status==2 → 离线; show_status==1 且 videoLoop==0 → 真直播; show_status==1 且 videoLoop==1 → 轮播/一起看(录播回放)
            is_live = (show_status == 1 and video_loop == 0)
            title = room_data.get('room_name', '无标题')
            cover = room_data.get('room_pic', '')
            if cover and cover.startswith('//'):
                cover = 'https:' + cover

            show_time = room_data.get('show_time')
            start_time_dt = None
            if show_time:
                if isinstance(show_time, (int, float)):
                    start_time_dt = datetime.fromtimestamp(show_time)
                else:
                    try:
                        start_time_dt = datetime.strptime(str(show_time), "%Y-%m-%d %H:%M:%S")
                    except Exception:
                        start_time_dt = None

            return {
                "is_live": is_live,
                "title": title,
                "cover": cover,
                "start_time": start_time_dt,
                "url": f"https://www.douyu.com/{room_id}",
                "platform_name": "斗鱼"
            }
        except Exception as e:
            logger.error(f"斗鱼检测异常 {room_id}: {e}")
            return None

    # --- Huya API ---
    def _get_huya_info(self, room_id: str, room_name: str = ""):
        if not self.session:
            return None
        try:
            def _parse_profile_room(data: dict):
                d = data.get('data', {})
                live_status = d.get('liveStatus')
                real_live_status = d.get('realLiveStatus')
                # 虎牙 liveStatus 取值通常为 "ON" / "OFF"
                is_live = (live_status == 'ON') or (real_live_status == 'ON')
                live_data = d.get('liveData') or {}
                title = live_data.get('introduction', '') or d.get('introduction', '') or '无标题'
                cover = live_data.get('screenshot', '') or d.get('screenshot', '')
                return {
                    "is_live": is_live,
                    "title": title,
                    "cover": cover,
                    "start_time": None,
                    "url": f"https://www.huya.com/{room_id}",
                    "platform_name": "虎牙"
                }

            # 方案1：尝试 mp.huya.com 的 profileRoom 接口（部分短号可直接查询）
            api_url = f"https://mp.huya.com/cache.php?m=Live&do=profileRoom&roomid={room_id}"
            api_resp = self.session.get(api_url, timeout=10, headers={"Referer": f"https://www.huya.com/{room_id}"})
            try:
                api_data = api_resp.json()
                if api_data.get('status') == 200:
                    return _parse_profile_room(api_data)
                elif api_data.get('status') == 422:
                    logger.debug(f"虎牙房间 {room_id} 短号不被 mp.huya.com 支持，尝试获取真实房间号")
            except Exception:
                pass

            # 方案2：从 PC 页面源码获取真实房间号或直播状态
            page_url = f"https://www.huya.com/{room_id}"
            page_resp = self.session.get(page_url, timeout=10)
            html = page_resp.text

            # 尝试从 __NEXT_DATA__ 中解析
            m = re.search(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', html, re.DOTALL)
            if m:
                try:
                    data = json.loads(m.group(1))
                    state = data.get('props', {}).get('pageProps', {}).get('roomInfo', {})
                    if state:
                        is_live = state.get('eLiveStatus', 0) == 2
                        title = state.get('sIntroduction', '') or state.get('sNick', '') or '无标题'
                        cover = state.get('sScreenshot', '')
                        real_profile_room = state.get('profileRoom') or state.get('roomId')
                        if real_profile_room and str(real_profile_room) != room_id and str(real_profile_room) != '0':
                            api_url2 = f"https://mp.huya.com/cache.php?m=Live&do=profileRoom&roomid={real_profile_room}"
                            api_resp2 = self.session.get(api_url2, timeout=10, headers={"Referer": f"https://www.huya.com/{room_id}"})
                            api_data2 = api_resp2.json()
                            if api_data2.get('status') == 200:
                                return _parse_profile_room(api_data2)
                        return {
                            "is_live": is_live,
                            "title": title,
                            "cover": cover,
                            "start_time": None,
                            "url": f"https://www.huya.com/{room_id}",
                            "platform_name": "虎牙"
                        }
                except Exception:
                    pass

            # 尝试从 window.HNF_GLOBAL_INIT 中解析
            m2 = re.search(r'window\.HNF_GLOBAL_INIT\s*=\s*(\{.*?\})\s*</script>', html, re.DOTALL)
            if m2:
                try:
                    data = json.loads(m2.group(1))
                    room = data.get('room', {})
                    is_live = room.get('eLiveStatus', 0) == 2
                    title = room.get('sIntroduction', '') or room.get('sNick', '') or '无标题'
                    cover = room.get('sScreenshot', '')
                    real_profile_room = room.get('profileRoom') or room.get('roomId')
                    if real_profile_room and str(real_profile_room) != room_id and str(real_profile_room) != '0':
                        api_url2 = f"https://mp.huya.com/cache.php?m=Live&do=profileRoom&roomid={real_profile_room}"
                        api_resp2 = self.session.get(api_url2, timeout=10, headers={"Referer": f"https://www.huya.com/{room_id}"})
                        api_data2 = api_resp2.json()
                        if api_data2.get('status') == 200:
                            return _parse_profile_room(api_data2)
                    return {
                        "is_live": is_live,
                        "title": title,
                        "cover": cover,
                        "start_time": None,
                        "url": f"https://www.huya.com/{room_id}",
                        "platform_name": "虎牙"
                    }
                except Exception:
                    pass

            # 页面正则匹配 profileRoom
            m3 = re.search(r'profileRoom["\']?\s*[:=]\s*["\']?(\d+)', html)
            if m3:
                real_profile_room = m3.group(1)
                if real_profile_room != room_id and real_profile_room != '0':
                    api_url2 = f"https://mp.huya.com/cache.php?m=Live&do=profileRoom&roomid={real_profile_room}"
                    api_resp2 = self.session.get(api_url2, timeout=10, headers={"Referer": f"https://www.huya.com/{room_id}"})
                    try:
                        api_data2 = api_resp2.json()
                        if api_data2.get('status') == 200:
                            return _parse_profile_room(api_data2)
                    except Exception:
                        pass

            # 方案3：通过主播名搜索获取真实房间号（需要 name 准确）
            if room_name:
                try:
                    search_url = (
                        f"https://search.cdn.huya.com/?m=Search&do=getSearchContent"
                        f"&q={room_name}&uid=0&v=1&typ=-5&livestate=0&rows=5"
                    )
                    search_resp = self.session.get(search_url, timeout=10)
                    search_data = search_resp.json()
                    for key, val in search_data.get('response', {}).items():
                        docs = val.get('docs', []) if isinstance(val, dict) else []
                        for doc in docs:
                            profile_room = doc.get('profileRoom') or doc.get('room_id') or doc.get('liveChannel')
                            if profile_room:
                                api_url2 = f"https://mp.huya.com/cache.php?m=Live&do=profileRoom&roomid={profile_room}"
                                api_resp2 = self.session.get(api_url2, timeout=10, headers={"Referer": f"https://www.huya.com/{room_id}"})
                                api_data2 = api_resp2.json()
                                if api_data2.get('status') == 200:
                                    return _parse_profile_room(api_data2)
                except Exception:
                    pass

            logger.warning(
                f"虎牙房间 {room_id} 检测失败。该短号可能不被 mp.huya.com 直接支持，"
                f"建议尝试获取真实房间号（profileRoom）后填入配置。参考方法："
                f"在浏览器打开 https://www.huya.com/{room_id}，按 F12 -> Network -> 搜索 profileRoom，"
                f"查看 cache.php?m=Live&do=profileRoom 请求里的 roomid 参数。"
            )
            return {
                "is_live": False,
                "title": '无标题',
                "cover": '',
                "start_time": None,
                "url": f"https://www.huya.com/{room_id}",
                "platform_name": "虎牙"
            }
        except Exception as e:
            logger.error(f"虎牙检测异常 {room_id}: {e}")
            return None

    def monitor_task(self):
        while self.running:
            try:
                for room in self.rooms:
                    key = room["key"]
                    platform = room["platform"]

                    if platform == "bili":
                        info = self._get_bili_info(room["id"])
                    elif platform == "douyu":
                        info = self._get_douyu_info(room["id"])
                    elif platform == "huya":
                        info = self._get_huya_info(room["id"], room["name"])
                    else:
                        continue

                    if not info:
                        continue

                    status = self.room_status[key]
                    current_live = info["is_live"]
                    last_live = status["last_status"]

                    if last_live is None:
                        status["last_status"] = current_live
                        if current_live:
                            status["has_sent_notice"] = True
                            status["live_start_time"] = info.get("start_time") or datetime.now()
                        continue

                    # 开播
                    if current_live and not last_live:
                        if not status["has_sent_notice"]:
                            msg = MessageChain().message(
                                f"【{info['platform_name']}】{room['name']} 开播了喵！\n"
                                f"标题：{info['title']}\n"
                                f"传送门：{info['url']}\n"
                                f"群友直播聚合：https://s1d-streams.pages.dev/"
                            )
                            self._send_to_all(msg)

                            status["has_sent_notice"] = True
                            status["live_start_time"] = info.get("start_time") or datetime.now()
                            logger.info(f"{room['name']} ({info['platform_name']}) 开播提醒已发送")

                    # 下播
                    elif not current_live and last_live:
                        status["has_sent_notice"] = False
                        status["live_start_time"] = None
                        msg = MessageChain().message(
                            f"【{info['platform_name']}】{room['name']} 的直播已结束。"
                        )
                        self._send_to_all(msg)
                        logger.info(f"{room['name']} ({info['platform_name']}) 下播提醒已发送")

                    status["last_status"] = current_live
            except Exception as e:
                logger.error(f"监控轮询异常: {e}")
            time.sleep(self.check_interval)

    @filter.command("liveinfo")
    async def liveinfo_command(self, event: AstrMessageEvent):
        active = []
        offline = []
        for room in self.rooms:
            s = self.room_status[room["key"]]
            p_tag = {
                "bili": "B站",
                "douyu": "斗鱼",
                "huya": "虎牙"
            }.get(room['platform'], room['platform'])
            if s["last_status"]:
                dur_str = ""
                if s["live_start_time"]:
                    diff = datetime.now() - s["live_start_time"]
                    dur_str = f" (已播{int(diff.total_seconds()//3600)}h{int((diff.total_seconds()%3600)//60)}m)"
                active.append(f"• [{p_tag}] {room['name']} - 直播中{dur_str}\n  链接: {s['live_url']}")
            else:
                offline.append(f"• [{p_tag}] {room['name']} - 休息中")

        res = "📺 直播间状态列表：\n\n群友直播聚合：https://s1d-streams.pages.dev/ \n\n"
        if active:
            res += "🔥 正在直播：\n" + "\n".join(active) + "\n\n"
        if offline:
            res += "💤 正在休息：\n" + "\n".join(offline)
        yield event.plain_result(res).use_markdown(False)

    @filter.event_message_type(filter.EventMessageType.GROUP_MESSAGE)
    async def on_group_message(self, event: AstrMessageEvent):
        gid = str(event.get_group_id())
        origin = event.unified_msg_origin
        if gid in self.target_groups and origin not in self.discovered_groups:
            self.discovered_groups.append(origin)
            self._save_persisted_groups()
            logger.info(f"动态发现群组会话: {origin}")

    async def terminate(self):
        self.running = False
        try:
            if self.session:
                self.session.close()
        except Exception:
            pass
        if self._monitor_thread and self._monitor_thread.is_alive():
            self._monitor_thread.join(timeout=5)
