from ml_ettj26.pipelines.curve_factory.public_bonds_mart.pipeline_dimension_batch import (
    create_pipeline,
)


def test_dimension_batch_pipeline_registers_duckdb_views_after_building_outputs():
    curve_pipeline = create_pipeline()

    assert {
        "build_public_bonds_curve_inputs_dimension_batch",
        "register_public_bonds_dimension_batch_duckdb_views",
    }.issubset({node.name for node in curve_pipeline.nodes})
    registration_node = next(
        node
        for node in curve_pipeline.nodes
        if node.name == "register_public_bonds_dimension_batch_duckdb_views"
    )
    assert set(registration_node.inputs) == {
        "params:duckdb.database_path",
        "params:public_bonds_curve_mart_dimension_batch.views",
        "mart_public_bonds_curve_inputs_dimension_batch",
        "mart_public_bonds_curve_calculation_failures_dimension_batch",
    }
