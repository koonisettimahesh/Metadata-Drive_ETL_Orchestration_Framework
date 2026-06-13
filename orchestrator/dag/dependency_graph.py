import networkx as nx
from typing import List, Dict, Any

class CycleDetectedError(Exception):
    def __init__(self, message: str, cycles: List[List[str]]):
        super().__init__(message)
        self.cycles = cycles

class DependencyGraph:
    def __init__(self):
        self.graph = nx.DiGraph()
        
    def build_from_pipelines(self, pipelines: List[Dict[str, Any]]):
        """
        Builds a directed graph of pipeline dependencies.
        Each pipeline dictionary must contain:
          - pipeline_name: str
          - dependencies: List[str]
        """
        pipeline_names = {p['pipeline_name'] for p in pipelines}
        
        # Add all active pipelines as nodes first
        for p in pipelines:
            self.graph.add_node(p['pipeline_name'], **p)
            
        # Add directed edges from dependency to pipeline
        for p in pipelines:
            name = p['pipeline_name']
            dependencies = p.get('dependencies') or []
            for dep in dependencies:
                # Add edge dep -> name if dep is in active pipelines
                if dep in pipeline_names:
                    self.graph.add_edge(dep, name)
                else:
                    # Ignore or log inactive dependencies
                    pass
                    
    def detect_cycles(self) -> List[List[str]]:
        """
        Returns a list of cycles in the directed graph.
        """
        return list(nx.simple_cycles(self.graph))
        
    def validate(self):
        """
        Validates the graph and raises CycleDetectedError if cycles are present.
        """
        cycles = self.detect_cycles()
        if cycles:
            cycle_strs = " -> ".join(cycles[0] + [cycles[0][0]])
            raise CycleDetectedError(
                f"Dependency cycle detected: {cycle_strs}", 
                cycles
            )
            
    def get_execution_order(self, exclude_cycles: bool = False) -> List[str]:
        """
        Returns a topologically sorted list of pipeline names.
        If exclude_cycles is True, cycle nodes (and their descendants) are removed
        and the rest of the graph is sorted. Otherwise, validate() is called first.
        """
        if not exclude_cycles:
            self.validate()
            return list(nx.topological_sort(self.graph))
        else:
            cycles = self.detect_cycles()
            if cycles:
                nodes_to_remove = set()
                for cycle in cycles:
                    for node in cycle:
                        nodes_to_remove.add(node)
                        if node in self.graph:
                            # Downstream tasks depending on cyclic tasks must also be removed
                            descendants = nx.descendants(self.graph, node)
                            nodes_to_remove.update(descendants)
                
                clean_graph = self.graph.copy()
                clean_graph.remove_nodes_from(nodes_to_remove)
                return list(nx.topological_sort(clean_graph))
            else:
                return list(nx.topological_sort(self.graph))
