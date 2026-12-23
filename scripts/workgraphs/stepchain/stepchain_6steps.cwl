cwlVersion: v1.2
class: Workflow
label: "One job of a 6-step Monte Carlo StepChain"
doc: |
  Runs cmsRun six times, each step reading the previous step's output:

    step1 GEN-SIM (wmLHEGS)  ->  step2 DIGI  ->  step3 HLT
      ->  step4 RECO (AODSIM)  ->  step5 MiniAODv2  ->  step6 NanoAODv9

  What the request fixes comes in one StepParams record per step, and what
  differs from job to job in first_lumi, first_event and max_events.
  Written for requests whose steps 4, 5 and 6 have KeepOutput=true.

requirements:
  SubworkflowFeatureRequirement: {}
  MultipleInputFeatureRequirement: {}
  SchemaDefRequirement:
    types:
      # Written here only: cwltool takes a second definition of the same type
      # for another type, and its pack replaces a shared one by an $import,
      # which DiracX refuses. cmssw_step.cwl takes Any instead.
      - name: StepParams
        type: record
        doc: What the request fixes for one step.
        fields:
          - {name: cmssw_version, type: string, doc: "CMSSW release, e.g. CMSSW_10_6_47"}
          - {name: scram_arch, type: string, doc: "e.g. slc7_amd64_gcc700"}
          - {name: pset, type: File, doc: "Base PSet, gzipped and base64-encoded"}
          - name: output_module
            type: string
            doc: Output module whose file, <output_module>.root, is passed on or kept.
          - {name: number_of_threads, type: int}
          - {name: number_of_streams, type: int, doc: "0 is CMSSW's default"}
          - {name: memory_mb, type: int, doc: "Memory for cmsRun, in MB"}

inputs:
  step1: "#StepParams"
  step2: "#StepParams"
  step3: "#StepParams"
  step4: "#StepParams"
  step5: "#StepParams"
  step6: "#StepParams"
  first_lumi: int
  first_event: long
  max_events:
    type: int
    doc: Events step 1 generates. The other steps read all they are given.
  report_to_condor:
    type: boolean
    default: false
    doc: Add the Condor status service to every step (only useful inside an HTCondor job).

steps:
  cmsRun1:
    run: cmssw_step.cwl
    in:
      params: step1
      first_lumi: first_lumi
      first_event: first_event
      max_events: max_events
      step_label: {default: cmsRun1}
      report_to_condor: report_to_condor
    out: [output, tweak_json, job_report, stdout_log, stderr_log]

  cmsRun2:
    run: cmssw_step.cwl
    in:
      params: step2
      first_lumi: first_lumi
      first_event: first_event
      max_events: {default: -1}
      input_file: cmsRun1/output
      step_label: {default: cmsRun2}
      report_to_condor: report_to_condor
    out: [output, tweak_json, job_report, stdout_log, stderr_log]

  cmsRun3:
    run: cmssw_step.cwl
    in:
      params: step3
      first_lumi: first_lumi
      first_event: first_event
      max_events: {default: -1}
      input_file: cmsRun2/output
      step_label: {default: cmsRun3}
      report_to_condor: report_to_condor
    out: [output, tweak_json, job_report, stdout_log, stderr_log]

  cmsRun4:
    run: cmssw_step.cwl
    in:
      params: step4
      first_lumi: first_lumi
      first_event: first_event
      max_events: {default: -1}
      input_file: cmsRun3/output
      step_label: {default: cmsRun4}
      report_to_condor: report_to_condor
    out: [output, tweak_json, job_report, stdout_log, stderr_log]

  cmsRun5:
    run: cmssw_step.cwl
    in:
      params: step5
      first_lumi: first_lumi
      first_event: first_event
      max_events: {default: -1}
      input_file: cmsRun4/output
      step_label: {default: cmsRun5}
      report_to_condor: report_to_condor
    out: [output, tweak_json, job_report, stdout_log, stderr_log]

  cmsRun6:
    run: cmssw_step.cwl
    in:
      params: step6
      first_lumi: first_lumi
      first_event: first_event
      max_events: {default: -1}
      input_file: cmsRun5/output
      step_label: {default: cmsRun6}
      report_to_condor: report_to_condor
    out: [output, tweak_json, job_report, stdout_log, stderr_log]

outputs:
  # Steps with KeepOutput=true; steps 1-3 are intermediate.
  aodsim: {type: File, outputSource: cmsRun4/output}
  miniaodsim: {type: File, outputSource: cmsRun5/output}
  nanoaodsim: {type: File, outputSource: cmsRun6/output}

  # Per-step bookkeeping, in step order.
  job_reports:
    type: File[]
    outputSource: [cmsRun1/job_report, cmsRun2/job_report, cmsRun3/job_report,
                   cmsRun4/job_report, cmsRun5/job_report, cmsRun6/job_report]
    linkMerge: merge_flattened
  tweaks:
    type: File[]
    outputSource: [cmsRun1/tweak_json, cmsRun2/tweak_json, cmsRun3/tweak_json,
                   cmsRun4/tweak_json, cmsRun5/tweak_json, cmsRun6/tweak_json]
    linkMerge: merge_flattened
  logs:
    type: File[]
    outputSource: [cmsRun1/stdout_log, cmsRun1/stderr_log, cmsRun2/stdout_log, cmsRun2/stderr_log,
                   cmsRun3/stdout_log, cmsRun3/stderr_log, cmsRun4/stdout_log, cmsRun4/stderr_log,
                   cmsRun5/stdout_log, cmsRun5/stderr_log, cmsRun6/stdout_log, cmsRun6/stderr_log]
    linkMerge: merge_flattened
