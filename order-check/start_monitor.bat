@echo off
cd /d C:\projects\low-low-up
call conda activate python310
python order-check\account_monitor.py 
