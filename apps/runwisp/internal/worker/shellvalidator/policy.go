// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package shellvalidator

import "strings"

// blockedCommands contains commands that a dispatched task must not invoke.
// Matching is performed against the executable basename, so absolute paths
// do not bypass the policy.
var blockedCommands = map[string]struct{}{
	"su": {}, "sudo": {}, "doas": {}, "runuser": {},
	"sh": {}, "bash": {}, "dash": {}, "zsh": {}, "ksh": {}, "mksh": {}, "fish": {},
	"pwd": {}, "whoami": {}, "chown": {}, "chmod": {}, "tail": {},
	"ssh": {}, "scp": {}, "apt": {}, "apt-get": {}, "pacman": {},
	"dnf": {}, "dpkg": {}, "cd": {}, "adduser": {}, "useradd": {},
	"passwd": {}, "ping": {}, "traceroute": {}, "telnet": {}, "ip": {},
	"wget": {}, "curl": {}, "git": {}, "mv": {}, "rm": {},
	"postgres": {}, "psql": {}, "mysql": {}, "python": {}, "python3": {},
	"pgcli": {}, "pg_ctl": {}, "mongod": {}, "eval": {},

	// Prevent common indirect execution and script-loading paths from
	// hiding a blocked executable from the syntax-tree inspection.
	"command": {}, "builtin": {}, "exec": {}, "source": {}, ".": {}, "xargs": {},
	"alias": {}, "unalias": {}, "hash": {}, "trap": {}, "sed": {},
	"find": {}, "env": {}, "nohup": {}, "setsid": {}, "timeout": {},
	"awk": {}, "gawk": {}, "mawk": {}, "perl": {}, "ruby": {},
	"node": {}, "nodejs": {}, "php": {}, "lua": {}, "busybox": {}, "toybox": {},
	"systemctl": {}, "service": {}, "init": {}, "reboot": {}, "shutdown": {},
	"mount": {}, "umount": {}, "fdisk": {}, "mkfs": {}, "iptables": {}, "nft": {},
	"crontab": {}, "at": {}, "userdel": {}, "groupadd": {}, "groupdel": {},
	"nc": {}, "ncat": {}, "netcat": {}, "socat": {}, "docker": {}, "podman": {}, "kubectl": {},

	// Decoders and cryptographic tools are denied to prevent scripts from
	// turning encoded/encrypted file contents into executable text.
	"base64": {}, "openssl": {}, "gpg": {}, "gpg2": {}, "age": {},
	"xxd": {}, "uudecode": {}, "uudeview": {}, "iconv": {}, "od": {}, "hexdump": {}, "strings": {},
}

// BlockedCommand reports whether name is explicitly denied by the policy.
func BlockedCommand(name string) bool {
	if _, blocked := blockedCommands[name]; blocked {
		return true
	}
	return strings.HasPrefix(name, "python3.") || name == "python2"
}
