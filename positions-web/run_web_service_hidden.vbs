' =====================================================================
' Hidden launcher for the Positions Web service (no cmd window).
'
' Task Scheduler action:  wscript.exe //B "...\run_web_service_hidden.vbs"
'
' It starts run_web_service.bat with a HIDDEN window (style 0), so no
' console pops up -- and therefore nothing can be closed by accident.
' Output still goes to positions-web\logs\web.log (the .bat redirects it).
' =====================================================================
Option Explicit

Dim sh, fso, here, bat
Set sh  = CreateObject("WScript.Shell")
Set fso = CreateObject("Scripting.FileSystemObject")

here = fso.GetParentFolderName(WScript.ScriptFullName)
bat  = fso.BuildPath(here, "run_web_service.bat")

If Not fso.FileExists(bat) Then
    WScript.Quit 2
End If

' 0 = hidden window, False = do not wait for it to finish
sh.Run """" & bat & """", 0, False
WScript.Quit 0
