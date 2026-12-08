#!/bin/sh

SCRIPT_HOME=$(cd "$(dirname "$0")" && pwd) || exit 1
cd "$SCRIPT_HOME/.." || exit 1
./mvnw clean package -DskipTests assembly:assembly || exit 1

cd $SCRIPT_HOME/target/datax/plugin/writer/

if [ -d "eswriter" ]; then
    tar -zcvf eswriter.tgz eswriter
    cp eswriter.tgz $SCRIPT_HOME
    cd $SCRIPT_HOME
ansible-playbook -i hosts main.yml -u vagrant -k
fi




