from orchestrator.dag.dependency_graph import DependencyGraph

def test_dag_topological_sort():
    pipelines = [
        {"pipeline_name": "pipeline-A", "dependencies": []},
        {"pipeline_name": "pipeline-B", "dependencies": ["pipeline-A"]},
        {"pipeline_name": "pipeline-C", "dependencies": ["pipeline-B"]},
    ]
    dag = DependencyGraph()
    dag.build_from_pipelines(pipelines)
    
    order = dag.get_execution_order()
    assert order == ["pipeline-A", "pipeline-B", "pipeline-C"]
