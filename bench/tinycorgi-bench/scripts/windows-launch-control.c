/* Benchmark-only control for one extra CreateProcessW with inherited stdio. */
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <stdio.h>

int wmain(int argc, wchar_t **argv) {
    if (argc != 3) {
        return 64;
    }
    STARTUPINFOW startup = {0};
    startup.cb = sizeof(startup);
    startup.dwFlags = STARTF_USESTDHANDLES;
    startup.hStdInput = GetStdHandle(STD_INPUT_HANDLE);
    startup.hStdOutput = GetStdHandle(STD_OUTPUT_HANDLE);
    startup.hStdError = GetStdHandle(STD_ERROR_HANDLE);
    PROCESS_INFORMATION child = {0};
    if (!CreateProcessW(argv[1], argv[2], NULL, NULL, TRUE, 0, NULL, NULL, &startup, &child)) {
        fwprintf(stderr, L"CreateProcessW failed: %lu\n", GetLastError());
        return 125;
    }
    CloseHandle(child.hThread);
    DWORD status = 125;
    if (WaitForSingleObject(child.hProcess, 30000) != WAIT_OBJECT_0) {
        TerminateProcess(child.hProcess, status);
        WaitForSingleObject(child.hProcess, 2000);
    } else {
        GetExitCodeProcess(child.hProcess, &status);
    }
    CloseHandle(child.hProcess);
    return (int)status;
}
