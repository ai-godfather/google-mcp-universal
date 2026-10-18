@echo off
rem google-mcp-universal: stable launch command for the Google Ads MCP server (stdio) on Windows.
rem Register this file in MCP clients instead of "<venv python> google_ads_mcp.py": it runs the server with the
rem repository's virtualenv and gives clients and security tools (for example HOL Guard) a stable executable name.
set "GMU_ROOT=%~dp0.."
if not exist "%GMU_ROOT%\.venv\Scripts\python.exe" (
  echo google-mcp-universal: .venv\Scripts\python.exe not found - follow INSTALL.md 1>&2
  exit /b 1
)
"%GMU_ROOT%\.venv\Scripts\python.exe" "%GMU_ROOT%\skills\google-mcp-universal\google_ads_mcp.py" %*
