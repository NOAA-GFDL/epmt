from pathlib import Path

from mkdocs.structure.files import File


def on_files(files, config):
    readme = Path(config.config_file_path).resolve().with_name("README.md")
    files.append(File.generated(config, "README.md", abs_src_path=str(readme)))
