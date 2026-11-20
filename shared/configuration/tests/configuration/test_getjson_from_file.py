from airflow_shared.configuration.parser import AirflowConfigParser


def test_getjson_from_file(tmp_path):
    json_file = tmp_path / "config.json"
    json_file.write_text('{"name": "test"}')

    config = AirflowConfigParser()
    config.read_string(
        f"""
        [test]
        json_file = {json_file}
        """
    )

    assert config.getjson("test", "json") == {"name": "test"}