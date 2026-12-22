#!/bin/sh
# Run a parcel with cwltool, standing in for the parcel wrapper.
#
# Usage: run_parcel.sh <process.json[#entry]> <job.json>
#
# cwltool is installed with pip into a virtual environment first, so the
# worker node needs python3 (cwltool needs 3.9 or later) and outbound
# internet access. What the node is and what each step does goes to the
# job's output and error, as in the September proof of concept.
set -eu

echo "=== Node"
hostname
date
pwd
cat /etc/redhat-release 2>/dev/null || cat /etc/os-release 2>/dev/null || true
command -v python3 && python3 --version
if ! python3 -c 'import sys; sys.exit(sys.version_info < (3, 9))'; then
    echo "=== python3 is older than 3.9, which cwltool needs: giving up"
    exit 1
fi

# The ads HTCondor writes for the job and for the slot it runs in
for ad in _CONDOR_JOB_AD _CONDOR_MACHINE_AD; do
    eval "path=\${$ad:-}"
    if [ -n "$path" ] && [ -r "$path" ]; then
        echo "=== $ad ($path)"
        cat "$path"
    else
        echo "=== $ad: not set"
    fi
done

echo "=== Environment (values of names with TOKEN, SECRET, PASSWORD or KEY hidden)"
printenv | sort | sed -E 's/^([^=]*(TOKEN|SECRET|PASSWORD|KEY)[^=]*)=.*/\1=<hidden>/'

echo "=== Job files"
ls -la
echo "--- job.json"
cat job.json
echo

set -x
python3 -m venv cwltool-venv
cwltool-venv/bin/pip --version
cwltool-venv/bin/pip install --quiet --disable-pip-version-check cwltool
cwltool-venv/bin/cwltool --version

rc=0
cwltool-venv/bin/cwltool --no-container "$1" "$2" || rc=$?
set +x

echo
echo "=== cwltool exit code: $rc"
date
ls -la
exit "$rc"
