interface Graph {
    nodes: string[];
    edges: Array<{ id: string; left: string[]; right: string[] }>;
}

export interface Panel {
    graph: Graph;
    geometry: {
        bounds: [number, number, number, number];
        labels: string[];
        positions: Array<[number, number]>;
        paths: string[];
    };
}

export function layout(graph: Graph, options: { matrix: false }): { panels: Panel[] };
