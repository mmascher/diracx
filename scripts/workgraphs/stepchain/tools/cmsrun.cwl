cwlVersion: v1.2
class: CommandLineTool
label: "cmsRun"
doc: |
  Runs cmsRun on the tweaked PSet of one step. Fails on a non-zero exit code
  and on errors in the framework job report.

requirements:
  NetworkAccess:
    networkAccess: true   # conditions (Frontier) and pileup (xrootd)
  ResourceRequirement:
    coresMin: $(inputs.number_of_threads)
    ramMin: $(inputs.memory_mb)
  InitialWorkDirRequirement:
    listing:
      - entryname: Pset.pkl
        entry: $(inputs.pset_pkl)
      - entryname: Pset_cmsRun.py
        entry: |
          import FWCore.ParameterSet.Config as cms  # WMCore does this, so do we
          import pickle
          with open('Pset.pkl', 'rb') as f:
              process = pickle.load(f)

hints:
  DockerRequirement:
    dockerPull: cmssw/el7:x86_64

baseCommand: [bash, -c]
arguments:
  - |
    . "$(inputs.env_script.path)"
    cmssw_env_setup
    cmssw_project_enter "$(inputs.cmssw_project.path)" "$(inputs.scram_arch)"
    # input_file is this script's argument, if there is a previous step
    if [ $# -gt 0 ]; then ln -s "$1" input.root; fi
    export FRONTIER_LOG_LEVEL=warning
    report="$(inputs.step_label)-job_report.xml"
    cmsRun -j "$report" Pset_cmsRun.py
    cmssw_check_cmsrun $? "$report"
  - cmsrun

inputs:
  cmssw_project: Directory
  scram_arch: string
  pset_pkl: File
  output_module: string
  number_of_threads: int
  memory_mb: int
  step_label: string
  input_file:
    type: File?
    inputBinding: {position: 1}
    doc: Output of the previous step. Unset for the first step.
  env_script:
    type: File
    default: {class: File, location: ../cmssw_env.sh}

stdout: $(inputs.step_label)-stdout.log
stderr: $(inputs.step_label)-stderr.log

outputs:
  output:
    type: File
    doc: The file written by output_module; input of the next step.
    outputBinding: {glob: $(inputs.output_module).root}
  job_report:
    type: File
    outputBinding: {glob: $(inputs.step_label)-job_report.xml}
  stdout_log: stdout
  stderr_log: stderr
