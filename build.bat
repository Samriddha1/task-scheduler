@echo off
echo === Task Scheduler — Windows Build ===

REM ─── Option A: CMake + MinGW / MSVC ───────────────────────────────────────
if exist "C:\Program Files\CMake\bin\cmake.exe" (
    set CMAKE="C:\Program Files\CMake\bin\cmake.exe"
) else (
    set CMAKE=cmake
)

mkdir build 2>nul
cd build
%CMAKE% .. -G "MinGW Makefiles" -DCMAKE_BUILD_TYPE=Release 2>nul
if errorlevel 1 (
    %CMAKE% .. -DCMAKE_BUILD_TYPE=Release
)
%CMAKE% --build . --config Release
cd ..

if exist "build\task_scheduler.exe" (
    echo.
    echo === Running ===
    build\task_scheduler.exe
) else if exist "build\Release\task_scheduler.exe" (
    echo.
    echo === Running ===
    build\Release\task_scheduler.exe
) else (
    echo.
    echo Build output not found. Check errors above.
)
pause
