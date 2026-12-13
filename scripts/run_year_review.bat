@echo off
REM ------------------------------------------------------------------------
REM Corpus-wide year review, with the fact reads it needs. Local Windows only.
REM
REM One paid run: every plan's minutes read by Haiku as Message Batches (about
REM $33 on the 2026-12-12 dry run), then one Sonnet shortlist and one Opus
REM write (about $3). The budget below is a hard ceiling. The reads are cached
REM in plan_note_fact_reads, so a second run pays only for the write, and the
REM plan year notes (scripts.build_plan_notes) reuse them.
REM
REM Runs on the code in this folder as it stands: no git pull.
REM
REM Manual run:
REM   scripts\run_year_review.bat
REM Price it without spending:
REM   .venv\Scripts\python.exe -m scripts.build_year_review
REM ------------------------------------------------------------------------

setlocal
set PYTHONIOENCODING=utf-8
cd /d C:\Users\james\PycharmProjects\PensionPlanIntelligence
if not exist logs mkdir logs
set TASK=year_review
set LOG=logs\%TASK%.log
set BUDGET=45

echo. >> "%LOG%"
echo === [%DATE% %TIME%] Starting %TASK% === >> "%LOG%"

.venv\Scripts\python.exe -m scripts.build_year_review --approve --budget %BUDGET% >> "%LOG%" 2>&1
set CODE=%ERRORLEVEL%
if not "%CODE%"=="0" (
    .venv\Scripts\python.exe -m scripts.notify_failure %TASK% build_year_review "%LOG%" %CODE%
    echo === [%DATE% %TIME%] %TASK% exited %CODE% === >> "%LOG%"
    exit /b %CODE%
)

echo === [%DATE% %TIME%] %TASK% completed === >> "%LOG%"
endlocal
exit /b 0
