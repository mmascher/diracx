cwlVersion: v1.2
class: CommandLineTool
label: "Create the scram project area"
doc: |
  Loads the CMS environment from /cvmfs and runs `scram project` for the
  release of one step. The project area is passed on as a Directory to the
  pset tweak and cmsRun tools of the same step.

hints:
  DockerRequirement:
    dockerPull: cmssw/el7:x86_64

baseCommand: [bash, -c]
arguments:
  - |
    . "$(inputs.env_script.path)"
    cmssw_env_setup
    cmssw_project_create "$(inputs.cmssw_version)" "$(inputs.scram_arch)"

inputs:
  cmssw_version: string
  scram_arch: string
  env_script:
    type: File
    default: {class: File, location: ../cmssw_env.sh}

outputs:
  cmssw_project:
    type: Directory
    outputBinding: {glob: $(inputs.cmssw_version)}
