@echo off
rem Mo trang demo Track B: bam dup vao file nay.
chcp 65001 >nul
title Demo Track B - giu cua so nay mo trong luc demo
cd /d "%~dp0"
set PYTHONUTF8=1
set "PY=python"
if exist ".venv\Scripts\python.exe" set "PY=.venv\Scripts\python.exe"
"%PY%" -c "import sys" >nul 2>nul
if errorlevel 1 (
  echo.
  echo   May nay chua cai Python. Hay cai Python 3.10 tro len tu python.org,
  echo   nho danh dau o "Add python.exe to PATH", roi mo lai file nay.
  echo.
  pause
  exit /b 1
)
"%PY%" -c "import fastapi, uvicorn, requests, httpx, pydantic, pytest" >nul 2>nul
if errorlevel 1 (
  echo.
  echo   Dang cai cac thu vien ghi trong requirements.txt, chi can lam mot lan...
  "%PY%" -m pip install -r requirements.txt
)
"%PY%" demo_track_b\may_chu.py
if errorlevel 1 pause
