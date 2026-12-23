cwlVersion: v1.2
class: CommandLineTool
label: "Apply this job's values to the base PSet"
doc: |
  Replaces WMCore's SetupCMSSWPset: writes the tweak, then uses the
  cmssw-wm-tools shipped with CMSSW to pickle the base PSet, apply the tweak,
  fix up maxEvents and set the random seeds.

  The cmsRun tool gives the previous step's output the name input.root, and
  every step writes <output_module>.root.

hints:
  DockerRequirement:
    dockerPull: cmssw/el7:x86_64

baseCommand: [bash, -c]
arguments:
  - |
    . "$(inputs.env_script.path)"
    cmssw_env_setup
    cmssw_project_enter "$(inputs.cmssw_project.path)" "$(inputs.scram_arch)"
    base64 -d "$(inputs.base_pset.path)" | gunzip > PSet_base.py || exit $EXIT_CFG_GEN

    tweak="$(inputs.step_label)-tweak.json"
    echo '{' > "$tweak"
    # input_file is this script's argument, if there is a previous step
    if [ $# -gt 0 ]; then cat >> "$tweak" <<EOT
      "process.source.fileNames": "customTypeCms.untracked.vstring(['file:input.root'])",
    EOT
    fi
    cat >> "$tweak" <<EOT
      "process.options.numberOfThreads": "customTypeCms.untracked.uint32($(inputs.number_of_threads))",
      "process.options.numberOfStreams": "customTypeCms.untracked.uint32($(inputs.number_of_streams))",
      "process.maxEvents": "customTypeCms.untracked.PSet(input=cms.untracked.int32($(inputs.max_events)))",
      "process.source.firstRun": "customTypeCms.untracked.uint32(1)",
      "process.source.firstLuminosityBlock": "customTypeCms.untracked.uint32($(inputs.first_lumi))",
      "process.source.firstEvent": "customTypeCms.untracked.uint32($(inputs.first_event))",
      "process.$(inputs.output_module).fileName": "customTypeCms.untracked.string('file:$(inputs.output_module).root')"
    }
    EOT

    pkl="--input_pkl Pset.pkl --output_pkl Pset.pkl"
    edm_pset_pickler.py --input PSet_base.py --output_pkl Pset.pkl || exit $EXIT_CFG_GEN
    edm_pset_tweak.py $pkl --json "$tweak" --create_untracked_psets || exit $EXIT_CFG_GEN
    cmssw_handle_nEvents.py $pkl || exit $EXIT_CFG_GEN
    # Without it every job of the request would generate the same events
    cmssw_handle_random_seeds.py $pkl --seeding AutomaticSeeding || exit $EXIT_CFG_GEN
    if [ "$(inputs.report_to_condor)" = true ]; then
      cmssw_handle_condor_status_service.py $pkl --name "$(inputs.step_label)" || exit $EXIT_CFG_GEN
    fi
  - pset_tweak

inputs:
  cmssw_project: Directory
  scram_arch: string
  base_pset: {type: File, doc: "The PSet, gzipped and base64-encoded"}
  output_module: string
  number_of_threads: int
  number_of_streams: int
  first_lumi: int
  first_event: long
  max_events: int
  step_label: string
  report_to_condor: {type: boolean, default: false}
  input_file:
    type: File?
    inputBinding: {position: 1}
    doc: Output of the previous step. Unset for the first step.
  env_script:
    type: File
    default: {class: File, location: ../cmssw_env.sh}

outputs:
  pset_pkl:
    type: File
    outputBinding: {glob: Pset.pkl}
  tweak_json:
    type: File
    doc: The tweak that was applied, for provenance.
    outputBinding: {glob: $(inputs.step_label)-tweak.json}
