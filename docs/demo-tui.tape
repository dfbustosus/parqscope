Output docs/demo-tui.gif
Set FontSize 13
Set Width 1400
Set Height 800
Set Theme "Catppuccin Mocha"
Set WindowBar Rings
Set Padding 16
Set TypingSpeed 18ms
Set Framerate 20
Set CursorBlink false
Env TERM "xterm-256color"
Env COLORTERM "truecolor"

# Reproducible live terminal demo of parqscope:
#   1) `parqscope demo --tui` — Catppuccin Mocha 2D Parquet X-Ray Heatmap
#      (sorted 93.8% pruned vs shuffled 0.0% pruned), ByteMap, HTTP Waterfall,
#      Diagnostics, Side-by-Side Diff + Engine Ranking + live S3 RTT simulator
#   2) `parqscope optimize` — counterfactual layout rewrite (-95.3%, 21.2x less
#      egress, 66 -> 4 causal S3 waves) + monthly/annual AWS S3 / R2 / GCS savings.
#
# Run from repo root:
#   cargo build --release && PATH="$PWD/target/release:$PATH" vhs docs/demo-tui.tape

Hide
Type "mkdir -p /tmp/parqscope-vhs && cd /tmp/parqscope-vhs && parqscope synth shuffled.parquet --layout shuffled --rows 262144 --row-group-rows 8192 >/dev/null 2>&1 && clear"
Enter
Sleep 2s
Show

Type "parqscope demo --rows 262144 --row-group-rows 8192 --tui"
Enter
Wait+Screen@20s /Trace Summary/
Sleep 1500ms
Type "j"
Sleep 900ms
Screenshot "/tmp/parqscope-vhs/01-heatmap-sorted.png"

# Flip to shuffled trace (0.0% pruned — full 32-RG scan)
Type "t"
Sleep 1800ms
Screenshot "/tmp/parqscope-vhs/02-heatmap-shuffled.png"

# Tab 2: Linear ByteMap & overlap ruler
Type "2"
Sleep 1800ms
Screenshot "/tmp/parqscope-vhs/03-bytemap.png"

# Tab 3: HTTP Request Waterfall
Type "3"
Sleep 1800ms
Screenshot "/tmp/parqscope-vhs/04-waterfall.png"

# Tab 4: Automated 14-Rule Diagnostics
Type "4"
Sleep 2000ms
Screenshot "/tmp/parqscope-vhs/05-diagnostics.png"

# Tab 5: Side-by-Side Diff + Engine Ranking Strip + live S3 RTT simulator
Type "5"
Sleep 1500ms
Type "+"
Sleep 450ms
Type "+"
Sleep 450ms
Type "+"
Sleep 2200ms
Screenshot "/tmp/parqscope-vhs/06-diff-rtt.png"

# Exit TUI cleanly and run live counterfactual optimizer
Type "q"
Sleep 800ms
Type "clear"
Enter
Sleep 300ms

Type 'parqscope optimize shuffled.parquet --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115" --codecs snappy,gzip -o opt.parquet'
Enter
Wait+Screen@30s /Cloud Egress/
Sleep 4s
Screenshot "/tmp/parqscope-vhs/07-optimize.png"
Sleep 1500ms

Hide
Type "rm -rf /tmp/parqscope-vhs/shuffled.parquet /tmp/parqscope-vhs/opt.parquet"
Enter
Sleep 200ms
