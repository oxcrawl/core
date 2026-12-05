#!/bin/sh
# List packages installed in the Ubuntu image and verify their copyright files.
set -eu
. /etc/os-release
test "$ID:$VERSION_ID" = ubuntu:26.04

export LC_ALL=C
packages=$(dpkg-query -W \
    -f='${db:Status-Status}\t${Package}\t${Architecture}\t${Version}\t${source:Package}\t${source:Version}\n')

printf '%s\n' "$packages" | awk -F '\t' '
    BEGIN {
        OFS = FS
        print "binary_package", "architecture", "binary_version", "source_package", "source_version", "copyright_file"
    }
    $1 == "installed" {
        installed++
        if (NF != 6 || $2 == "" || $3 == "" || $4 == "" || $5 == "" || $6 == "") {
            print "Incomplete dpkg metadata for " $2 > "/dev/stderr"
            failed = 1
            next
        }
        copyright = "/usr/share/doc/" $2 "/copyright"
        if ((getline line < copyright) != 1) {
            print "Missing or unreadable package copyright file: " copyright > "/dev/stderr"
            failed = 1
        }
        close(copyright)
        print $2, $3, $4, $5, $6, copyright
    }
    END {
        if (!installed) {
            print "No installed Ubuntu packages found" > "/dev/stderr"
            failed = 1
        }
        exit failed
    }'
