#!/bin/bash

# Installs RosettaDB: downloads the package for this machine, adds it to PATH and
# creates a first project.
#
# The version below is filled in by scripts/github_release.sh when a release is published,
# and the result is attached to that release as rosetta_setup.sh. Do not edit it by hand.
ROSETTA_VERSION="__ROSETTA_VERSION__"

if [[ "$ROSETTA_VERSION" == __*__ ]]; then
    echo "This copy of the script has no version filled in. Download the one attached to a release:"
    echo "https://github.com/rosettadb/rosetta/releases/latest/download/rosetta_setup.sh"
    exit 1
fi

# Determine the OS and Architecture
OS=$(uname -s)
ARCH=$(uname -m)

# Pick the package for this OS and architecture
PLATFORM=""
if [[ "$OS" == "Darwin" ]]; then
    if [[ "$ARCH" == "arm64" ]]; then
        echo "Running on macOS (ARM architecture)"
        PLATFORM="mac_aarch64"
    elif [[ "$ARCH" == "x86_64" ]]; then
        echo "Running on macOS (Intel architecture)"
        PLATFORM="mac_x64"
    else
        echo "Unknown architecture on macOS: $ARCH"
        exit 1
    fi
elif [[ "$OS" == "Linux" ]]; then
    if [[ "$ARCH" == "x86_64" ]]; then
        echo "Running on Linux (Intel/AMD architecture)"
        PLATFORM="linux-x64"
    elif [[ "$ARCH" == "aarch64" || "$ARCH" == "arm64" ]]; then
        echo "Running on Linux (ARM architecture)"
        PLATFORM="linux-aarch64"
    else
        echo "Unknown architecture on Linux: $ARCH"
        exit 1
    fi
else
    echo "Unsupported OS: $OS"
    exit 1
fi

ZIP_FILE="rosetta-${ROSETTA_VERSION}-${PLATFORM}.zip"
EXTRACTION_DIR="rosetta-${ROSETTA_VERSION}-${PLATFORM}"
URL="https://github.com/rosettadb/rosetta/releases/download/v${ROSETTA_VERSION}/${ZIP_FILE}"

# Download the ZIP file with curl, or with wget where curl is not installed
echo "Downloading $ZIP_FILE..."
if command -v curl >/dev/null 2>&1; then
    curl -fL --progress-bar "$URL" -o "$ZIP_FILE"
elif command -v wget >/dev/null 2>&1; then
    wget -q --show-progress "$URL" -O "$ZIP_FILE"
else
    echo "Neither curl nor wget is installed. Install one of them and run this script again."
    exit 1
fi

# Check if the download was successful
if [ $? -eq 0 ]; then
    echo "Download complete."
else
    echo "Download failed. Exiting."
    rm -f "$ZIP_FILE"
    exit 1
fi

# Extract the ZIP file
echo "Extracting $ZIP_FILE..."
unzip -q "$ZIP_FILE" -d "$EXTRACTION_DIR"

# Check if the extraction was successful
if [ $? -eq 0 ]; then
    echo "Extraction complete. Files are in $EXTRACTION_DIR."
else
    echo "Extraction failed. Exiting."
    exit 1
fi

# Cleanup: Remove the ZIP file
echo "Cleaning up..."
rm -f "$ZIP_FILE"

# Define the directory to add to PATH
EXTRACTION_DIR="$PWD/$EXTRACTION_DIR/$EXTRACTION_DIR/bin"

# Check if the directory exists
if [ ! -d "$EXTRACTION_DIR" ]; then
    echo "Directory $EXTRACTION_DIR does not exist. Exiting."
    exit 1
fi

# Make rosetta available for the rest of this script
export PATH="$EXTRACTION_DIR:$PATH"

# Detect the configuration file of the shell the user works in
SHELL_CONFIG=""
case "$(basename "${SHELL:-}")" in
    zsh) SHELL_CONFIG="$HOME/.zshrc" ;;
    bash) SHELL_CONFIG="$HOME/.bashrc" ;;
esac

if [ -z "$SHELL_CONFIG" ]; then
    echo "Could not determine shell configuration file. Add the following line manually:"
    echo "export PATH=\"$EXTRACTION_DIR:\$PATH\""
else
    echo "Adding $EXTRACTION_DIR to PATH..."
    if [ -f "$SHELL_CONFIG" ]; then
        # Backup the shell configuration file
        echo "Creating a backup of $SHELL_CONFIG..."
        cp "$SHELL_CONFIG" "$SHELL_CONFIG.bak"

        # Check for an existing Rosetta PATH line and replace it if found
        if grep -q "export PATH=.*rosetta" "$SHELL_CONFIG"; then
            echo "Replacing existing Rosetta PATH in $SHELL_CONFIG..."
            sed -i.bak "/export PATH=.*rosetta/d" "$SHELL_CONFIG"
        else
            echo "No existing Rosetta PATH found in $SHELL_CONFIG."
        fi
    fi

    # Add the new PATH line for Rosetta
    echo "Adding new PATH for Rosetta to $SHELL_CONFIG..."
    echo "export PATH=\"$EXTRACTION_DIR:\$PATH\"" >> "$SHELL_CONFIG"
    echo "PATH updated. Open a new terminal or run 'source $SHELL_CONFIG' to use rosetta there."
fi

# Prompt for project name with a default value
DEFAULT_PROJECT_NAME="my_rosetta_project"
read -p "Enter the project name (default: $DEFAULT_PROJECT_NAME): " PROJECT_NAME
PROJECT_NAME=${PROJECT_NAME:-$DEFAULT_PROJECT_NAME}

# Run the Rosetta init command
echo "Initializing Rosetta project: $PROJECT_NAME..."
rosetta init "$PROJECT_NAME"

if [ $? -eq 0 ]; then
    echo "Rosetta project '$PROJECT_NAME' initialized successfully."
    echo "Next steps:"
    echo "1. Navigate to the project directory: cd $PROJECT_NAME"
    echo "2. Configure your database connections in the 'main.conf' file inside the project directory."
    echo "3. Start using Rosetta commands"
else
    echo "Failed to initialize Rosetta project. Please check for errors."
fi
