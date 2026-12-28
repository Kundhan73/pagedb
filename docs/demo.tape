# Records docs/demo.gif with https://github.com/charmbracelet/vhs
Output docs/demo.gif
Set Shell bash
Set FontSize 17
Set Width 1080
Set Height 680
Set Padding 18
Set Theme "Catppuccin Mocha"
Set TypingSpeed 40ms
Set Framerate 20

Hide
Type `export PS1='\[\e[1;32m\]$\[\e[0m\] '; clear` Enter
Sleep 500ms
Show

Type "pagedb bank" Enter
Sleep 500ms
Type "put alice 100" Enter
Type "put bob 50" Enter
Sleep 700ms
Type "begin" Enter
Type "put alice 0" Enter
Type "checkpoint" Enter
Sleep 1200ms
Type "crash" Enter
Sleep 1500ms
Type "# alice's uncommitted 0 is on disk now. Reopen:" Enter
Sleep 700ms
Type "pagedb bank" Enter
Sleep 1500ms
Type "scan" Enter
Sleep 1500ms
Type "verify" Enter
Sleep 1200ms
Type "quit" Enter
Sleep 500ms
Type "# 1000 databases on a simulated disk that loses and tears writes:" Enter
Type "pagedb_test power_loss 1000" Enter
Wait+Screen /power_loss: ok/
Sleep 4s
