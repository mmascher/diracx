cwlVersion: v1.2
class: CommandLineTool
baseCommand: [echo]
inputs:
  - id: seed
    type: [File, string]
    inputBinding: {position: 1}
outputs:
  - id: out
    type: stdout
