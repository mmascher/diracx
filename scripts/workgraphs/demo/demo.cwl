cwlVersion: v1.2
class: Workflow
$namespaces: {dirac: "https://diracgrid.org/cwl#"}
label: Demo
hints:
  - class: dirac:Workgraph
    schema_version: "1.0"
    type: Demo
inputs:
  - id: seeds
    type: {type: array, items: [File, string]}
    dirac:Feeder: {name: Integer, args: {max_count: 10}}
steps:
  - id: echo
    run: echo.cwl
    hints:
      - class: dirac:Transformation
        packer: {name: FixedSize, args: {group_size: 2}}
    in:
      - {id: seed, source: seeds}
    out: [out]
outputs:
  - {id: results, type: File, outputSource: echo/out}
