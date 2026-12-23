#!/bin/sh
# Run a parcel with cwltool, standing in for the parcel wrapper.
#
# Usage: run_parcel.sh <process.json[#entry]> <job.json>
#
# cwltool runs in the container the job is already in, and starts none of its
# own: ask for the operating system the process needs with +REQUIRED_OS.
#
# It is installed with pip into a virtual environment first, so the worker
# node needs outbound internet access, and python3 3.9 or later. EL7 and EL8
# have an older one: there, the Python of CMSSW is taken from CVMFS.
#
# What the node is and what each step does goes to the job's output and
# error, as in the September proof of concept.
set -eu

# The last cwltool for Python 3.9, so that every node runs the same one.
# CMSSW's Python for EL7 has OpenSSL 1.0.2, which urllib3 2 refuses.
REQUIREMENTS="cwltool==3.1.20251031082601 urllib3<2"

# What the steps may need from the environment, which cwltool does not pass on
# by itself: grid credentials, and where the site's configuration and CMSSW are
PASS_ON="X509_USER_PROXY X509_CERT_DIR X509_VOMS_DIR BEARER_TOKEN_FILE SITECONFIG_PATH VO_CMS_SW_DIR"

echo "=== Node"
hostname
date
pwd
cat /etc/redhat-release 2>/dev/null || cat /etc/os-release 2>/dev/null || true

# Whether a python3 is recent enough for cwltool
recent() {
    "$1" -c 'import sys; sys.exit(sys.version_info < (3, 9))' 2>/dev/null
}

# Run a command with the Python that runs cwltool. Its settings stay in this
# subshell: a CMSSW Python's libraries must not reach the steps.
with_python() (
    if [ -n "$python_home" ]; then
        original_path=$PATH
        set +eu
        # shellcheck disable=SC1091
        . "$python_home/etc/profile.d/init.sh"
        # shellcheck disable=SC1091
        . "$python_home/etc/profile.d/dependencies-setup.sh"
        set -eu
        PATH=$original_path
    fi
    "$@"
)

python=python3
python_home=""
if ! recent python3; then
    major=$(sed -n 's/^VERSION_ID="\{0,1\}\([0-9]*\).*/\1/p' /etc/os-release)
    case "$major" in
        7) arch=slc7_amd64_gcc12 ;;
        *) arch=el${major}_amd64_gcc12 ;;
    esac
    for home in "/cvmfs/cms.cern.ch/$arch/external/python3"/3.9.14-*; do
        python_home=$home
    done
    python=$python_home/bin/python3
fi
echo "python3 for cwltool: $python"
if ! with_python recent "$python"; then
    echo "=== No python3 3.9 or later, which cwltool needs: giving up"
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

# Everything the steps write stays in the job's own directory, and is left
# there so that the logs of a step that fails can be saved
options="--no-container --leave-tmpdir --tmpdir-prefix $PWD/tmp/ --tmp-outdir-prefix $PWD/steps/"
for name in $PASS_ON; do
    if printenv "$name" > /dev/null; then
        options="$options --preserve-environment $name"
    fi
done

set -x
with_python "$python" -m venv cwltool-venv
# shellcheck disable=SC2086
with_python cwltool-venv/bin/pip install --quiet --disable-pip-version-check $REQUIREMENTS
with_python cwltool-venv/bin/cwltool --version

rc=0
# shellcheck disable=SC2086
with_python cwltool-venv/bin/cwltool $options "$1" "$2" || rc=$?
set +x

echo
echo "=== cwltool exit code: $rc"
if [ "$rc" -ne 0 ]; then
    # What the steps logged is in their own directories, which are not
    # transferred back
    find steps tmp -type f \( -name '*.log' -o -name '*-job_report.xml' -o -name '*-tweak.json' \) \
        > failed-logs.txt 2>/dev/null || true
    if [ -s failed-logs.txt ]; then
        tar czf failed-logs.tar.gz -T failed-logs.txt
        echo "=== Saved in failed-logs.tar.gz:"
        cat failed-logs.txt
    fi
    rm -f failed-logs.txt
fi
date
ls -la
exit "$rc"
