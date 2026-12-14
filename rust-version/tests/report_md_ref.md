## execve — 0 alerts


## file_create — 0 alerts


## connect — 1 alerts

| utc_time | task_name | task_pid | command_line | src_ip | dst_ip | dst_port | dst_public | fqdn | evidence |
|---|---|---|---|---|---|---|---|---|---|
| 2026-12-12T12:42:42.183664978Z | gitlab-runner | 1090171 | gitlab-runner run --user=gitlab-runner --working-directory=/home/gitlab-runner | :: | 2606:4700:90:0:f22e:fbec:5bed:a9b9 | 53 | True |  | public_egress |

## send_data — 1427 alerts

| utc_time | task_name | task_pid | command_line | src_ip | dst_ip | dst_port | data_size | data_entropy | dst_public | fqdn | evidence |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-12T12:42:43.772693311Z | sshd-auth | 1628354 | /usr/lib/openssh/sshd-auth -D -R | 10.255.255.135 | 90.113.119.212 | 39076 | 1040 | 4.7557225 | True |  | public_egress |
| 2026-12-12T12:42:43.870103145Z | sshd-auth | 1628354 | /usr/lib/openssh/sshd-auth -D -R | 10.255.255.135 | 90.113.119.212 | 39076 | 1580 | 7.826384 | True |  | public_egress |
| 2026-12-12T12:42:44.071808062Z | sshd-auth | 1628354 | /usr/lib/openssh/sshd-auth -D -R | 10.255.255.135 | 90.113.119.212 | 39076 | 256 | 7.20665 | True |  | public_egress |
| 2026-12-12T12:42:45.334021300Z | sshd-session | 1628382 | "sshd-session: pouchou [priv]" | 10.255.255.135 | 90.113.119.212 | 39076 | 648 | 7.718336 | True |  | public_egress |
| 2026-12-12T12:42:45.430932489Z | sshd-session | 1628382 | "sshd-session: pouchou [priv]" | 10.255.255.135 | 90.113.119.212 | 39076 | 348 | 7.3693852 | True |  | public_egress |
| 2026-12-12T12:43:19.733639138Z | sshd-auth | 1628712 | /usr/lib/openssh/sshd-auth -D -R | 10.255.255.135 | 90.113.119.212 | 59382 | 1040 | 4.747937 | True |  | public_egress |
| 2026-12-12T12:43:20.032893975Z | sshd-auth | 1628712 | /usr/lib/openssh/sshd-auth -D -R | 10.255.255.135 | 90.113.119.212 | 59382 | 1580 | 7.8147397 | True |  | public_egress |
| 2026-12-12T12:43:20.442898485Z | sshd-auth | 1628712 | /usr/lib/openssh/sshd-auth -D -R | 10.255.255.135 | 90.113.119.212 | 59382 | 256 | 7.1593847 | True |  | public_egress |
| 2026-12-12T12:43:20.853963343Z | sshd-session | 1628718 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 59382 | 640 | 7.6499634 | True |  | public_egress |
| 2026-12-12T12:43:21.157353765Z | sshd-session | 1628718 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 59382 | 356 | 7.3789005 | True |  | public_egress |
| 2026-12-12T12:43:27.602970362Z | sshd-auth | 1628937 | /usr/lib/openssh/sshd-auth -D -R | 10.255.255.135 | 90.113.119.212 | 60910 | 1040 | 4.7311215 | True |  | public_egress |
| 2026-12-12T12:43:27.701029881Z | sshd-auth | 1628937 | /usr/lib/openssh/sshd-auth -D -R | 10.255.255.135 | 90.113.119.212 | 60910 | 1580 | 7.817697 | True |  | public_egress |
| 2026-12-12T12:43:27.902646243Z | sshd-auth | 1628937 | /usr/lib/openssh/sshd-auth -D -R | 10.255.255.135 | 90.113.119.212 | 60910 | 256 | 7.1258297 | True |  | public_egress |
| 2026-12-12T12:43:28.117734799Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 640 | 7.739566 | True |  | public_egress |
| 2026-12-12T12:43:28.219909494Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 356 | 7.4124436 | True |  | public_egress |
| 2026-12-12T12:43:28.522033490Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 32804 | 7.9538627 | True |  | public_egress |
| 2026-12-12T12:43:28.522091035Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 32804 | 7.9581056 | True |  | public_egress |
| 2026-12-12T12:43:28.522902712Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 131216 | 7.952522 | True |  | public_egress |
| 2026-12-12T12:43:28.625302282Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 32804 | 7.960065 | True |  | public_egress |
| 2026-12-12T12:43:28.625359165Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 31796 | 7.9518313 | True |  | public_egress |
| 2026-12-12T12:43:28.827811181Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 32804 | 7.9515557 | True |  | public_egress |
| 2026-12-12T12:43:28.827929435Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 32804 | 7.955013 | True |  | public_egress |
| 2026-12-12T12:43:28.828164001Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 32804 | 7.9589176 | True |  | public_egress |
| 2026-12-12T12:43:28.828214644Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 32804 | 7.95685 | True |  | public_egress |
| 2026-12-12T12:43:28.828263406Z | sshd-session | 1628943 | "sshd-session: root [priv]" | 10.255.255.135 | 90.113.119.212 | 60910 | 32804 | 7.9532847 | True |  | public_egress |
… and 1402 more alerts not shown

## dns_query — 0 alerts


## kill — 0 alerts


## bpf_prog_load — 0 alerts


## mmap_exec — 0 alerts


## prctl — 0 alerts


## ioc — 0 alerts


## Summary — IP, ports and downloads

### Detected IPs / ports
| IP | Port | Connections |
|---|---|---|
| 90.113.119.212 | 60910 | 1417 |
| 90.113.119.212 | 39076 | 5 |
| 90.113.119.212 | 59382 | 5 |
| 2606:4700:90:0:f22e:fbec:5bed:a9b9 | 53 | 1 |

### Download URLs
_No download URL detected in the commands._

### Dropped / persistent files
_No suspicious dropped file._

