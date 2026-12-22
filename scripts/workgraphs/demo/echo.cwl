cwlVersion: v1.2
class: CommandLineTool
baseCommand: [echo]
inputs:
  # A parcel's inputs all come in one run
  - id: seeds
    type: int[]
    inputBinding: {position: 1}
outputs:
  - id: out
    type: stdout
