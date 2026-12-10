# @Project: https://github.com/Jedore/ctp.examples
# @File:    base_mdapi.py
# @Time:    21/07/2024 14:37
# @Author:  Jedore
# @Email:   jedorefight@gmail.com
# @Addr:    https://github.com/Jedore

import inspect
import os.path
import shutil
import sys
import time
from datetime import datetime as dt

import openctp_ctp
from openctp_ctp import tdapi

from config import config


class CTdSpiBase(tdapi.CThostFtdcTraderSpi):

    def __init__(self, conf=None):
        super().__init__()

        # 如果没有传入配置，则自动获取环境配置
        if conf is None:
            conf = config.get_env_config()

        self.print("启动交易Api")
        self._front = conf.get("td")
        self._user_id = conf.get("user_id")
        self._password = conf.get("password")
        self._authcode = conf.get("authcode")
        self._appid = conf.get("appid")
        self._broker_id = conf.get("broker_id")
        self._user_product_info = conf.get("user_product_info")

        self._is_login = False
        self._is_last = False
        self._trading_day = ""

        self._front_id = None
        self._session_id = None

        # 使用带进程 ID 的唯一流文件目录，避免同用户多实例或上次未正常退出时文件锁冲突
        pid = os.getpid()
        flat_dir = f"{self._user_id}_td_{pid}"
        if os.path.exists(flat_dir):
            try:
                shutil.rmtree(flat_dir)
            except Exception as e:
                self.print(f"[base_tdapi] 清理旧流目录失败: {e}")
        os.makedirs(flat_dir, exist_ok=True)
        flat_path = os.path.join(flat_dir, self._user_id)
        self.print(f" 流文件目录: {flat_dir}")

        self._api: tdapi.CThostFtdcTraderApi = tdapi.CThostFtdcTraderApi.CreateFtdcTraderApi(flat_path)

        self._log(" 投资者:", self._user_id)
        self._log(" API版本:", self._api.GetApiVersion())
        self._log(" 交易前置地址:", self._front)

        # 注册交易前置
        self._api.RegisterFront(self._front)
        # 注册交易回调实例
        self._api.RegisterSpi(self)
        # 订阅私有流
        self._api.SubscribePrivateTopic(tdapi.THOST_TERT_QUICK)
        # 订阅公有流
        self._api.SubscribePublicTopic(tdapi.THOST_TERT_QUICK)
        # 初始化交易实例
        self._api.Init()

        self._log(" 初始化完成")

        self.wait_login()

    @property
    def is_login(self):
        return self._is_login

    def __del__(self):
        # 释放实例
        # 防御：构造函数中途抛异常时 super().__init__ 未执行，对象没有 _api 属性；
        # 若直接 Release 会引发 AttributeError 并掩盖原始初始化报错，
        # 因此先 hasattr + 非空判断 + try/except 保证清理过程不抛异常。
        try:
            if hasattr(self, '_api') and self._api is not None:
                self._api.Release()
        except Exception as e:
            # 不使用 self.print（构造失败时 _print_lock 等也可能不存在），只用内置 print
            print(f"CTdSpiBase.__del__ 释放_api失败: {e}")

    def set_logger(self, logger):
        """注入日志记录器：登录/请求/响应阶段的输出同时写入日志文件。

        定时任务启动时无控制台，裸 print 会全部丢失；注入后即可在 pipeline.log
        里看到 CTP 握手全过程，便于排查「进程启动后静默消亡」。
        """
        self._logger = logger

    def _log(self, *args, **kwargs):
        """统一日志出口：优先写 logger，未注入时退回 stdout。"""
        logger = getattr(self, "_logger", None)
        if logger is not None:
            try:
                msg = " ".join(str(a) for a in args)
                logger.info(msg)
                return
            except Exception:
                pass
        print(*args, **kwargs)

    def _check_req(self, req, ret: int):
        """检查请求"""

        # 打印请求
        params = []
        for name, value in inspect.getmembers(req):
            # 输出所有首字母大写的字段
            if name[0].isupper():
                # 过滤密码字段
                if 'Password' in name:
                    continue
                params.append(f"{name}={value}")
        self._log(" 发送请求:", ",".join(params))

        # 检查请求结果
        error = {
            0: "成功",
            -1: "网络连接失败",
            -2: "未处理请求超过许可数",
            -3: "每秒发送请求数超过许可数",
        }.get(ret, "未知错误")
        if ret != 0:
            self._log(f" 请求失败: {ret}={error}")

    def _check_rsp(self, pRspInfo: tdapi.CThostFtdcRspInfoField, rsp=None, is_last: bool = True) -> bool:
        """检查响应

        :return: True: 成功   False: 失败
        """

        self._is_last = is_last
        if pRspInfo and pRspInfo.ErrorID != 0:
            self._log(f" 响应失败: ErrorID={pRspInfo.ErrorID}, ErrorMsg={pRspInfo.ErrorMsg}")
            return False

        if pRspInfo:
            self._log(f" 响应成功: ErrorID={pRspInfo.ErrorID}, ErrorMsg={pRspInfo.ErrorMsg}")
        # else:
        #     print(f" 响应成功: pRspInfo is None")

        if rsp:
            params = []
            for name, value in inspect.getmembers(rsp):
                # 输出所有首字母大写的字段
                if name[0].isupper():
                    params.append(f"{name}={value}")
            self._log(" 响应内容:", ",".join(params))
        else:
            self._log(" 响应内容: None")

        return True

    def _print_rtn(self, rsp_rtn, prefix: str = "", pRspInfo: tdapi.CThostFtdcRspInfoField = None):
        if rsp_rtn:
            params = []
            for name, value in inspect.getmembers(rsp_rtn):
                if name[0].isupper():
                    params.append(f"{name}={value}")
            self._log(f" {prefix}:", ",".join(params))
            if pRspInfo:
                self._log(f"\tErrorID={pRspInfo.ErrorID}, ErrorMsg={pRspInfo.ErrorMsg}")

    @staticmethod
    def print(*args, **kwargs):
        print(">>>> ", *args, **kwargs)
        print(dt.now().strftime(" [%Y-%m-%d %H:%M:%S.%f]"))

    def OnFrontConnected(self):
        """交易前置连接成功"""
        self.print("交易前置连接成功")

        self.print("客户端认证请求")

        req = tdapi.CThostFtdcReqAuthenticateField()
        req.BrokerID = self._broker_id
        req.UserID = self._user_id
        req.AppID = self._appid
        req.AuthCode = self._authcode
        req.UserProductInfo = self._user_product_info
        self._check_req(req, self._api.ReqAuthenticate(req, 0))

    def OnFrontDisconnected(self, nReason: int):
        """交易前置连接断开"""
        self.print("交易前置连接断开: nReason=", nReason)

    def OnRspAuthenticate(self, pRspAuthenticateField: tdapi.CThostFtdcRspAuthenticateField,
                          pRspInfo: tdapi.CThostFtdcRspInfoField, nRequestID: int, bIsLast: bool):
        """ 客户端认证响应 """
        if not self._check_rsp(pRspInfo, pRspAuthenticateField):
            return

        self.print("用户登录请求")
        # 登录
        req = tdapi.CThostFtdcReqUserLoginField()
        req.BrokerID = self._broker_id
        req.UserID = self._user_id
        req.Password = self._password
        req.UserProductInfo = self._user_product_info
        if sys.platform == "darwin":
            # Mac
            self._check_req(req, self._api.ReqUserLogin(req, 0, 0, ""))
        else:
            # Linux/Windows
            self._check_req(req, self._api.ReqUserLogin(req, 0))

    def OnRspUserLogin(self, pRspUserLogin: tdapi.CThostFtdcRspUserLoginField, pRspInfo: tdapi.CThostFtdcRspInfoField,
                       nRequestID: int, bIsLast: bool):
        """ 登录请求响应 """
        if not self._check_rsp(pRspInfo, pRspUserLogin):
            return

        self._trading_day = pRspUserLogin.TradingDay
        self._front_id = pRspUserLogin.FrontID
        self._session_id = pRspUserLogin.SessionID
        self._is_login = True

        self._log(" ---")
        self._log(" 交易日:", self._trading_day)
        self._log(" 交易系统名称:", pRspUserLogin.SystemName)
        if openctp_ctp.__version__ > '6.6.7':
            self._log(" 后台版本信息:", pRspUserLogin.SysVersion)

    def wait_login(self, timeout=20):
        # 登录成功后继续；超时抛出，避免无限静默阻塞
        t0 = time.time()
        while True:
            time.sleep(1)
            if self.is_login:
                break
            if timeout and time.time() - t0 > timeout:
                raise TimeoutError(
                    f"交易前置登录超时({timeout}s)：请检查前置地址/网络/认证码，或该时段柜台是否允许登录"
                )

    def wait_last(self):
        while True:
            time.sleep(1)
            if self._is_last:
                break
        input("\n\n Enter any key to exit ...\n")


if __name__ == "__main__":
    spi = CTdSpiBase()

    spi.wait_last()
