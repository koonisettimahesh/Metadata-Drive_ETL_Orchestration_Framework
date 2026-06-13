import pytest
from orchestrator.dag.dependency_graph import DependencyGraph, CycleDetectedError

def test_cycle_detection():
    pipelines = [
        {"pipeline_name": "cycle-A", "dependencies": ["cycle-B"]},
        {"pipeline_name": "cycle-B", "dependencies": ["cycle-A"]},
    ]
    dag = DependencyGraph()
    dag.build_from_pipelines(pipelines)
    
    with pytest.raises(CycleDetectedError) as exc_info:
        dag.validate()
        
    assert "Dependency cycle detected" in str(exc_info.value)
    assert len(exc_info.value.cycles) > 0
