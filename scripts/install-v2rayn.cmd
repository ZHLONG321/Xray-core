@echo off
set /p "V2RAYN_DIRECTORY=Folder containing v2rayN.exe: "
uv run --script "%~dp0install-v2rayn.py" "%V2RAYN_DIRECTORY%"
pause
