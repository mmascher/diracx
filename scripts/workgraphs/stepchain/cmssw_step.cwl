cwlVersion: v1.2
class: Workflow
label: "One StepChain step: scram project -> PSet tweak -> cmsRun"
doc: |
  The CMS environment is loaded inside each tool (see cmssw_env.sh), because
  environment changes do not carry over from one CWL step to the next.

requirements:
  StepInputExpressionRequirement: {}

inputs:
  params: {type: Any, doc: "What the request fixes: a StepParams of stepchain_6steps.cwl"}
  first_lumi: int
  first_event: long
  max_events: int
  input_file: {type: File?, doc: "Output of the previous step. Unset for the first step."}
  step_label:
    type: string
    doc: Name of the step in this job (cmsRun1, cmsRun2, ...); prefixes its log, report and tweak files.
  report_to_condor: {type: boolean, default: false}

steps:
  project:
    run: tools/scram_project.cwl
    in:
      cmssw_version: {source: params, valueFrom: $(self.cmssw_version)}
      scram_arch: {source: params, valueFrom: $(self.scram_arch)}
    out: [cmssw_project]

  tweak:
    run: tools/pset_tweak.cwl
    in:
      cmssw_project: project/cmssw_project
      scram_arch: {source: params, valueFrom: $(self.scram_arch)}
      base_pset: {source: params, valueFrom: $(self.pset)}
      output_module: {source: params, valueFrom: $(self.output_module)}
      number_of_threads: {source: params, valueFrom: $(self.number_of_threads)}
      number_of_streams: {source: params, valueFrom: $(self.number_of_streams)}
      first_lumi: first_lumi
      first_event: first_event
      max_events: max_events
      input_file: input_file
      step_label: step_label
      report_to_condor: report_to_condor
    out: [pset_pkl, tweak_json]

  cmsrun:
    run: tools/cmsrun.cwl
    in:
      cmssw_project: project/cmssw_project
      scram_arch: {source: params, valueFrom: $(self.scram_arch)}
      pset_pkl: tweak/pset_pkl
      output_module: {source: params, valueFrom: $(self.output_module)}
      number_of_threads: {source: params, valueFrom: $(self.number_of_threads)}
      memory_mb: {source: params, valueFrom: $(self.memory_mb)}
      input_file: input_file
      step_label: step_label
    out: [output, job_report, stdout_log, stderr_log]

outputs:
  output: {type: File, outputSource: cmsrun/output}
  tweak_json: {type: File, outputSource: tweak/tweak_json}
  job_report: {type: File, outputSource: cmsrun/job_report}
  stdout_log: {type: File, outputSource: cmsrun/stdout_log}
  stderr_log: {type: File, outputSource: cmsrun/stderr_log}
