# @Project: https://github.com/Jedore/ctp.examples
# @File:    base_mdapi.py
# @Time:    21/07/2024 14:42
# @Author:  Jedore
# @Email:   jedorefight@gmail.com
# @Addr:    https://github.com/Jedore

import inspect
import os.path
import time
import typing
from datetime import datetime as dt

import openctp_ctp
from openctp_ctp import mdapi

from config import config


class CMdSpiBase(mdapi.CThostFtdcMdSpi):

    def __init__(self, conf=None, logger=None):
        super().__init__()

        # 登录阶段日志出口：未注入时退回 stdout（定时任务无控制台会丢失）
        self._logger = logger

        # 如果没有传入配置，则自动获取环境配置
        if conf is None:
            conf = config.get_env_config()

        self.print("启动行情Api")
        self._front = conf.get("md")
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

        flat_dir = self._user_id + "_md"
        if not os.path.exists(flat_dir):
            os.mkdir(flat_dir)
        flat_path = os.path.join(flat_dir, self._user_id)

        self._api: mdapi.CThostFtdcMdApi = mdapi.CThostFtdcMdApi.CreateFtdcMdApi(flat_path)

        self._log(" 投资者:", self._user_id)
        self._log(" API版本:", self._api.GetApiVersion())
        self._log(" 行情前置地址:", self._front)

        # 注册行情前置
        self._api.RegisterFront(self._front)
        # 注册行情回调实例
        self._api.RegisterSpi(self)
        # 初始化行情实例
        self._api.Init()

        self._log(" 初始化完成")

        self.wait_login()

    @property
    def is_login(self):
        return self._is_login

    def __del__(self):
        # 释放实例，防止异常时未创建 _api 导致 AttributeError
        try:
            if hasattr(self, '_api') and self._api is not None:
                self._api.Release()
        except Exception as e:
            print(f"CMdSpiBase.__del__ 释放_api失败: {e}")

    def set_logger(self, logger):
        """注入日志记录器：行情登录/请求/响应阶段的输出同时写入日志文件。"""
        self._logger = logger

    def _log(self, *args, **kwargs):
        """统一日志出口：优先写 logger，未注入时退回 stdout。"""
        logger = getattr(self, "_logger", None)
        if logger is not None:
            try:
                logger.info(" ".join(str(a) for a in args))
                return
            except Exception:
                pass
        print(*args, **kwargs)

    def _check_req(self, req, ret: int):
        """检查请求"""

        # 打印请求
        params = []
        if isinstance(req, typing.Sequence):
            params = req
        else:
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

    def _check_rsp(self, pRspInfo: mdapi.CThostFtdcRspInfoField, rsp=None, is_last: bool = True) -> bool:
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

    def _print_rtn(self, rsp_rtn, prefix: str = ''):
        if rsp_rtn:
            params = []
            for name, value in inspect.getmembers(rsp_rtn):
                if name[0].isupper():
                    params.append(f"{name}={value}")
            self._log(f" {prefix}:", ",".join(params))

    @staticmethod
    def print(*args, **kwargs):
        print(">>>> ", *args, **kwargs)
        print(dt.now().strftime(" [%Y-%m-%d %H:%M:%S.%f]"))

    def OnFrontConnected(self):
        """行情前置连接成功"""
        self.print("行情前置连接成功")

        self.print("用户登录请求")
        # 登录 doc: https://ctpdoc.jedore.top/6.6.9/HQJK/CTHOSTFTDCMDAPI/REQUSERLOGIN/
        req = mdapi.CThostFtdcReqUserLoginField()
        req.BrokerID = self._broker_id
        req.UserID = self._user_id
        req.Password = self._password
        req.UserProductInfo = self._user_product_info
        self._check_req(req, self._api.ReqUserLogin(req, 0))

    def OnFrontDisconnected(self, nReason: int):
        """行情前置连接断开"""
        self.print("行情前置连接断开: nReason=", nReason)

    def OnRspUserLogin(self, pRspUserLogin: mdapi.CThostFtdcRspUserLoginField, pRspInfo: mdapi.CThostFtdcRspInfoField,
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
        self._log(" FrontID:", self._front_id)
        self._log(" SessionID:", self._session_id)

    def wait_login(self):
        # 登录成功后继续
        while True:
            time.sleep(1)
            if self.is_login:
                break

    def wait_last(self):
        while True:
            time.sleep(1)
            if self._is_last:
                break
        input("\n\n Enter any key to exit ...\n")


if __name__ == "__main__":
    spi = CMdSpiBase()

    spi.wait_last()
