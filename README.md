```markdown
# Quick Start

Download it:
```sh
git clone <this repository> && cd <it>

```

You will (probably) need a Python version of 3.11 or higher, a Rust version that supports Cargo Lockfile v4 (like 1.100), and a an Container Engine (Podman or Docker) that supports Open Containers Initiative (OCI) Containers and Container Images. See recommend setup section for help with the first two.

This guide will use linux commands, but the source code should theoretically work on windows and macos with some adjustments

## Becoming a volenteer

For now we need to build the container image. This will be fixed later with a dockerhub image, but for this prototype we need to build:

```sh
podman build -f docker/node/Dockerfile -t starsathome-node . # replace podman with docker or another container engine if needed

```

This can take a VERY long time since it has to install an ubuntu container, mesa, the mesa SDK, etc. and run some smoke test to make sure that it built correctly. So just wait for an error or an clean output ending with something like 'Successfully tagged localhost/starsathome-node:latest'

We can then join the network by spinning up the container using the join code: sahnet_fb57464c305e8c28a048ccf5f74d67e6822c33d2e0e98c64a7a02e704c2ce201_endpointabx35wxar4k7nvqhji3cgbd7mloyxae3vy4zbqk4aelp5tfg54lxeayaenuhi5dqom5c6l3vonstcljrfzzgk3dbpexg4mbonfzg62bonruw42zof4aqacsyaajmmpibabamt2434gbag

```sh
podman run -d --name <container_nickname> --restart unless-stopped \
    -e STARSATHOME_JOIN=sahnet_... \
    -e STARSATHOME_NAME="<node_nickname>" \
    -e STARSATHOME_ACCOUNT=... \ 
    -e STARSATHOME_THREADS=4 \
    -v starsathome:/var/lib/starsathome \
    -v sidequest-caches:/var/lib/starsathome/caches \
    starsathome-node

```

### Founding a network

To make the first volunteer for a new network we need to name it and establish the rules:

```sh
docker run --rm -v starsathome:/var/lib/starsathome starsathome-node found --name "my-network" --min-grid-size 6

```

Where '--min-grid-size 6' changes the default minimum grid size from 50 down to 6. Other rules and their defaults can be listed with 'docker run --rm starsathome-node found --help'

Then we need to spin up the first volunteer:

```sh
docker run -d --name starsathome --restart unless-stopped \
    -e STARSATHOME_NAME="founder" \
    -v starsathome:/var/lib/starsathome \
    starsathome-node

```

To get the join code for this network run: 'docker exec starsathome starsathome-node join-code'

## Requesting a grid

To request a grid we will need to build the python library. This is just a temp step with the prototype since we will add a pypi in a later version. I recommend having a python virtual environment for this stage. You will also need a rust toolchain (see recommended setup or 'curl https://sh.rustup.rs | sh' to install rust)

```sh
pip install . # in the root dir of this repo

```

Then we can request a grid using a grid.toml, examples can be found in ./examples/ and well use one of these below

```sh
starsathome join sahnet_...                         # joins a network
starsathome queue                                   # shows the current nodes, storage, volenteers, etc.
starsathome preview ./examples/zams_grid/grid.toml  # preview a submission
starsathome submit examples/zams_grid/grid.toml     # example output: "Submitted batch 3f9a1c..." where 3f9a1c is the batch number
starsathome status                                  # your batches
starsathome status <batch_number> --wait --interval 10
starsathome tasks <batch_number>
starsathome fetch <batch_number> -o result

```

## Recommended setup

So your having problems with Python or Rust? Here's a way to setup a portable version of both right in your github repo.

First let's make direcotry to store this all (starting from the repo root)

```sh
mkdir ./.software/

```

### Rust

Well do Rust via [rustup](https://rust-lang.github.io/rustup/) first to be safe cause I don't know if this works in the vice versa atm. Soo let's make a buildup portable:

```sh
export RUST_TOOLCHAIN="${RUST_TOOLCHAIN:-stable}"
export RUSTUP_HOME="$PWD/.software/rustup"
export CARGO_HOME="$PWD/.software/cargo"
mkdir -p "$RUSTUP_HOME" "$CARGO_HOME"
export PATH="$CARGO_HOME/bin:$PATH"
curl --proto '=https' --tlsv1.2 -sSf [https://sh.rustup.rs](https://sh.rustup.rs) | sh -s -- -y --no-modify-path --default-toolchain "$RUST_TOOLCHAIN"
rustc --version && cargo --version  # verify both work and source to .software/cargo/bin

```

### UV

Here we install [UV](https://docs.astral.sh/uv/) to help us manage python next

```sh
export UV_INSTALL_DIR="$PWD/.software/uv-bin"
mkdir -p "$UV_INSTALL_DIR"
export PATH="$UV_INSTALL_DIR:$PATH"
curl -LsSf [https://astral.sh/uv/install.sh](https://astral.sh/uv/install.sh) | UV_NO_MODIFY_PATH=1 sh

```

### Python

Now we will use UV to install python

```sh
export PYTHON_VERSION="${PYTHON_VERSION:-3.12}"
uv python install "$PYTHON_VERSION"
PYTHON_BIN_DIR="$(cd "$(dirname "$(uv python find "$PYTHON_VERSION" --no-system)")" && pwd)"
export PATH="$PYTHON_BIN_DIR:$PATH"

```

Then we can setup a virtual environment for python

```sh
export VENV_DIR="$PWD/.venv"
uv venv --seed "$VENV_DIR" --python "$PYTHON_VERSION"
source "$VENV_DIR/bin/activate"

```

### Activation

Since these tools may need to be activated again in the future I also recommend making an activation script like so:

```sh
cat > "$PWD/.software/activate.sh" <<EOF "$VENV_DIR/bin/activate" CARGO_HOME="$CARGO_HOME" EOF PATH="$UV_INSTALL_DIR:$PYTHON_BIN_DIR:$CARGO_HOME/bin:\$PATH" RUSTUP_HOME="$RUSTUP_HOME" UV_INSTALL_DIR="$UV_INSTALL_DIR" UV_PYTHON_INSTALL_DIR="$UV_PYTHON_INSTALL_DIR" ``` export source>

```
