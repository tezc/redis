set system_name [string tolower [exec uname -s]]

if {$system_name eq {linux}} {
    start_server {tags {"oom-score-adj external:skip"}} {
        proc get_oom_score_adj {{pid ""}} {
            if {$pid == ""} {
                set pid [srv 0 pid]
            }
            set fd [open "/proc/$pid/oom_score_adj" "r"]
            set val [gets $fd]
            close $fd

            return $val
        }

        proc set_oom_score_adj {score {pid ""}} {
            if {$pid == ""} {
                set pid [srv 0 pid]
            }
            set fd [open "/proc/$pid/oom_score_adj" "w"]
            puts $fd $score
            close $fd
        }

        proc debug_dump {why} {
            puts "DEBUG-OOM: $why (ms since bgsave: [expr {[clock milliseconds] - $::dbg_t0}])"
            catch {puts "DEBUG-OOM pid_max: [exec cat /proc/sys/kernel/pid_max] server pid: [srv 0 pid]"}
            catch {puts "DEBUG-OOM pgrep: [exec sh -c "ls -l /usr/bin/pgrep; pgrep -P [srv 0 pid]; echo rc=\$?"]"}
            catch {puts "DEBUG-OOM ps:\n[exec sh -c {ps -eo pid,ppid,etime,args | grep -E 'redis-server|redis-rdb|PID' | tail -60}]"}
            catch {puts "DEBUG-OOM log:\n[exec tail -n 40 [srv 0 stdout]]"}
            flush stdout
        }

        test {CONFIG SET oom-score-adj works as expected} {
            set base [get_oom_score_adj]

            # Enable oom-score-adj, check defaults
            r config set oom-score-adj-values "10 20 30"
            r config set oom-score-adj yes

            assert {[get_oom_score_adj] == [expr $base + 10]}

            # Modify current class
            r config set oom-score-adj-values "15 20 30"
            assert {[get_oom_score_adj] == [expr $base + 15]}

            # Check replica class
            r replicaof localhost 1
            assert {[get_oom_score_adj] == [expr $base + 20]}
            r replicaof no one
            assert {[get_oom_score_adj] == [expr $base + 15]}

            # Check child process
            r set key-a value-a
            r config set rdb-key-save-delay 1000000
            r bgsave

            set ::dbg_t0 [clock milliseconds]
            if {[catch {set child_pid [get_child_pid 0]} e]} {
                debug_dump "get_child_pid failed: $e"; after 1500; debug_dump "1.5s later"; error $e
            }
            puts "DEBUG-OOM ok: server [srv 0 pid] child $child_pid, [expr {[clock milliseconds] - $::dbg_t0}] ms after bgsave reply"
            if {![file exists /proc/$child_pid]} { debug_dump "child $child_pid has no /proc entry"; after 1500; debug_dump "1.5s later" }
            # Wait until background child process to setOOMScoreAdj success.
            wait_for_condition 100 10 {
                [get_oom_score_adj $child_pid] == [expr $base + 30]
            } else {
                fail "Set oom-score-adj of background child process is not ok"
            }
        }

        # Determine whether the current user is unprivileged
        set original_value [exec cat /proc/self/oom_score_adj]
        catch {
            set fd [open "/proc/self/oom_score_adj" "w"]
            puts $fd -1000
            close $fd
        } e
        # Failed oom-score-adj tests can only run unprivileged
        if {[string match "*permission denied*" $e]} {
            test {CONFIG SET oom-score-adj handles configuration failures} {
                # Bad config
                r config set oom-score-adj no
                r config set oom-score-adj-values "-1000 -1000 -1000"

                # Make sure it fails
                catch {r config set oom-score-adj yes} e
                assert_match {*Failed to set*} $e

                # Make sure it remains off
                assert {[r config get oom-score-adj] == "oom-score-adj no"}

                # Fix config
                r config set oom-score-adj-values "0 100 100"
                r config set oom-score-adj yes

                # Make sure it fails
                catch {r config set oom-score-adj-values "-1000 -1000 -1000"} e
                assert_match {*Failed*} $e

                # Make sure previous values remain
                assert {[r config get oom-score-adj-values] == {oom-score-adj-values {0 100 100}}}
            }
        } else {
            # Restore the original oom_score_adj value
            set fd [open "/proc/self/oom_score_adj" "w"]
            puts $fd $original_value
            close $fd
        }

        test {CONFIG SET oom-score-adj-values doesn't touch proc when disabled} {
            set orig_osa [get_oom_score_adj]
            
            set other_val1 [expr $orig_osa + 1]
            set other_val2 [expr $orig_osa + 2]
            
            r config set oom-score-adj no
            
            set_oom_score_adj $other_val2
            assert_equal [get_oom_score_adj] $other_val2

            r config set oom-score-adj-values "$other_val1 $other_val1 $other_val1"
            
            assert_equal [get_oom_score_adj] $other_val2
        }

        test {CONFIG SET oom score restored on disable} {
            r config set oom-score-adj no
            set custom_oom [expr [get_oom_score_adj] + 1]
            set_oom_score_adj $custom_oom
            assert_equal [get_oom_score_adj] $custom_oom

            r config set oom-score-adj-values "9 9 9" oom-score-adj yes
            assert_equal [get_oom_score_adj] [expr 9+$custom_oom]

            r config set oom-score-adj no
            assert_equal [get_oom_score_adj] $custom_oom
        }

        test {CONFIG SET oom score relative and absolute} {
            r config set oom-score-adj no
            set base_oom [get_oom_score_adj]

            set custom_oom 9
            r config set oom-score-adj-values "$custom_oom $custom_oom $custom_oom" oom-score-adj relative
            assert_equal [get_oom_score_adj] [expr $base_oom+$custom_oom]

            set custom_oom [expr [get_oom_score_adj] + 1]
            r config set oom-score-adj-values "$custom_oom $custom_oom $custom_oom" oom-score-adj absolute
            assert_equal [get_oom_score_adj] $custom_oom
        }

        test {CONFIG SET out-of-range oom score} {
            assert_error {ERR *must be between -2000 and 2000*} {r config set oom-score-adj-values "-2001 -2001 -2001"} 
            assert_error {ERR *must be between -2000 and 2000*} {r config set oom-score-adj-values "2001 2001 2001"} 
        }
    }
}
