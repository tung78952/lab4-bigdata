@echo off
echo ========================================
echo Push project len GitHub
echo ========================================

cd /d %~dp0

echo.
echo [1/6] Khoi tao Git repository...
git init

echo.
echo [2/6] Add tat ca files...
git add .

echo.
echo [3/6] Commit changes...
git commit -m "Update: Background Remover Pro - Customized version with green screen effect"

echo.
echo [4/6] Set remote repository...
git remote remove origin 2>nul
git remote add origin https://github.com/tung78952/lab4-bigdata.git

echo.
echo [5/6] Force push (ghi de repo cu)...
git push -u origin main --force

echo.
echo [6/6] HOAN THANH!
echo.
echo Project da duoc push len: https://github.com/tung78952/lab4-bigdata
echo.
pause
