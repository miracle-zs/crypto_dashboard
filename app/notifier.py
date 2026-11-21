
import requests
import os
from dotenv import load_dotenv
from app.logger import logger

load_dotenv()

# 从环境变量读取 Server酱 Key (兼容 config.ini 的情况，但这里我们优先用 .env)
# 你可以在 .env 中添加 SERVERCHAN_SENDKEY=xxxx
SERVERCHAN_SENDKEY = os.getenv('SERVERCHAN_SENDKEY')
SERVERCHAN_API = "https://sctapi.ftqq.com/{SERVERCHAN_SENDKEY}.send"

def send_server_chan_notification(title: str, content: str) -> bool:
    """
    发送 Server酱 通知

    Args:
        title: 标题
        content: 内容 (支持 Markdown)
    Returns:
        bool: 发送成功返回 True，未配置或发送失败返回 False
    """
    if not SERVERCHAN_SENDKEY:
        logger.warning("未配置 SERVERCHAN_SENDKEY，跳过发送通知")
        return False

    url = SERVERCHAN_API.format(SERVERCHAN_SENDKEY=SERVERCHAN_SENDKEY)
    data = {
        "title": title,
        "desp": content
    }

    try:
        # 使用简单的 requests，不依赖复杂的 Session/Proxy 配置
        # 如果需要代理，可以读取环境变量
        proxies = None
        http_proxy = os.getenv('HTTP_PROXY')
        https_proxy = os.getenv('HTTPS_PROXY')
        if http_proxy or https_proxy:
            proxies = {
                "http": http_proxy,
                "https": https_proxy
            }

        response = requests.post(url, data=data, proxies=proxies, timeout=10)
        response.raise_for_status()

        try:
            res_data = response.json()
        except Exception:
            res_data = {}

        if isinstance(res_data, dict):
            code = res_data.get("code")
            errno = res_data.get("errno")
            if code == 0 or errno == 0:
                logger.info(f"通知已发送: {title}")
                return True
            if code is not None or errno is not None:
                err_msg = res_data.get("message") or res_data.get("errmsg") or res_data.get("info") or "Unknown error"
                logger.error(f"ServerChan通知发送失败: code={code}, errno={errno}, msg={err_msg}")
                return False

        logger.info(f"通知已发送: {title}")
        return True
    except Exception as e:
        logger.error(f"发送通知失败: {e}")
        return False
