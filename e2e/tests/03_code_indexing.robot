*** Settings ***
Documentation       Push fixture code into ruby- and java-named projects, then enable the
...                 dedicated namespace and verify the code-graph (files, definitions,
...                 structural DEFINES + IMPORTS edges) lands in the property graph via the
...                 Orbit query API. Every assertion goes through /api/v4/orbit/query — the
...                 system under test. Enabling after the pushes makes indexing dispatch
...                 deterministic: no code task can race the push.

Resource            gitlab.resource
Resource            orbit.resource
Resource            git.resource

Suite Setup         Run Keywords    Attach To Shared Fixture    AND    Push Weather Fixtures
...                 AND    Set Engine Definition Types


*** Variables ***
${RUBY_FIXTURE_DIR}     /fixtures/ruby/weather-app
${JAVA_FIXTURE_DIR}     /fixtures/java/weather-app

# Expected fixture cardinalities (must match e2e/fixtures/*/weather-app/).
${RUBY_FILE_COUNT}      ${8}
${JAVA_FILE_COUNT}      ${8}
${CODE_GRAPH_INCREMENTAL}       %{CODE_GRAPH_INCREMENTAL=false}
${RUBY_ALERT_SOURCE}            module WeatherApp\n  class Alert\n    def initialize(message)\n      @message = message\n    end\n  end\nend\n


*** Test Cases ***
Ruby Weather Project Is Pushed And Indexed
    [Documentation]    The ruby fixture is pushed during suite setup so both repos index
    ...                concurrently; wait until the project node appears via Orbit.
    [Tags]    code-indexing
    Wait For Node Indexed    Project    ${RUBY_PROJECT}[id]    ${RUBY_PROJECT}[name]    timeout=180s

Java Weather Project Is Pushed And Indexed
    [Documentation]    The java fixture is pushed during suite setup so both repos index
    ...                concurrently; wait until the project node appears via Orbit.
    [Tags]    code-indexing
    Wait For Node Indexed    Project    ${JAVA_PROJECT}[id]    ${JAVA_PROJECT}[name]    timeout=180s

Ruby Project Code Graph Has Expected Files And Definitions
    [Documentation]    Assert exact File count and presence of canonical Ruby definitions
    ...                (Module, Classes, instance + singleton methods).
    [Tags]    code-indexing    code-graph
    ${pid}=    Set Variable    ${RUBY_PROJECT}[id]
    File Count For Project Is    ${pid}    ${RUBY_FILE_COUNT}
    Definition Count For Project Is At Least    ${pid}    ${15}
    Definition Exists In Project    ${pid}    WeatherApp                              ${MODULE_TYPE}
    Definition Exists In Project    ${pid}    WeatherApp::Forecast                    Class
    Definition Exists In Project    ${pid}    WeatherApp::CLI                         Class
    Definition Exists In Project    ${pid}    WeatherApp::Formatter                   Class
    Definition Exists In Project    ${pid}    WeatherApp::WeatherService              Class
    Definition Exists In Project    ${pid}    WeatherApp::UnknownCityError            Class
    Definition Exists In Project    ${pid}    WeatherApp::Forecast::temperature_f     Method
    Definition Exists In Project    ${pid}    WeatherApp::CLI::run                    Method
    Definition Exists In Project    ${pid}    WeatherApp::CLI::run                    ${SINGLETON_METHOD_TYPE}

Ruby Project Code Graph Has Expected Containment Edges
    [Documentation]    Assert structural DEFINES edges (Module→Class, Class→Method,
    ...                File→top-level Definition) for the ruby fixture.
    [Tags]    code-indexing    code-graph
    ${pid}=    Set Variable    ${RUBY_PROJECT}[id]
    Defines Edge Exists Between Definitions    ${pid}
    ...    WeatherApp                                  WeatherApp::Forecast
    Defines Edge Exists Between Definitions    ${pid}
    ...    WeatherApp                                  WeatherApp::CLI
    Defines Edge Exists Between Definitions    ${pid}
    ...    WeatherApp::Forecast                        WeatherApp::Forecast::temperature_f
    Defines Edge Exists Between Definitions    ${pid}
    ...    WeatherApp::CLI                             WeatherApp::CLI::run
    Defines Edge Exists Between File And Definition    ${pid}
    ...    lib/weather_app.rb                          WeatherApp
    Defines Edge Exists Between File And Definition    ${pid}
    ...    lib/weather_app/forecast.rb                 WeatherApp::Forecast

Java Project Code Graph Has Expected Files And Definitions
    [Documentation]    Assert exact File count and presence of canonical Java definitions
    ...                (Classes spread across cli/model/service/formatter packages, plus
    ...                an Enum and a Record).
    [Tags]    code-indexing    code-graph
    ${pid}=    Set Variable    ${JAVA_PROJECT}[id]
    File Count For Project Is    ${pid}    ${JAVA_FILE_COUNT}
    Definition Count For Project Is At Least    ${pid}    ${20}
    Definition Exists In Project    ${pid}    com.example.weather.Main                                Class
    Definition Exists In Project    ${pid}    com.example.weather.Main.run                            Method
    Definition Exists In Project    ${pid}    com.example.weather.cli.Cli                             Class
    Definition Exists In Project    ${pid}    com.example.weather.cli.Cli.parse                       Method
    Definition Exists In Project    ${pid}    com.example.weather.service.WeatherService              Class
    Definition Exists In Project    ${pid}    com.example.weather.service.WeatherService.fetch        Method
    Definition Exists In Project    ${pid}    com.example.weather.service.UnknownCityException        Class
    Definition Exists In Project    ${pid}    com.example.weather.formatter.Formatter                 Class
    Definition Exists In Project    ${pid}    com.example.weather.formatter.Formatter.Format          Enum
    Definition Exists In Project    ${pid}    com.example.weather.model.Forecast                      ${RECORD_TYPE}

Java Project Code Graph Has Expected Containment Edges
    [Documentation]    Assert DEFINES edges (Class→Method, File→top-level Class, Enum→EnumConstant)
    ...                for the java fixture.
    [Tags]    code-indexing    code-graph
    ${pid}=    Set Variable    ${JAVA_PROJECT}[id]
    Defines Edge Exists Between Definitions    ${pid}
    ...    com.example.weather.Main                            com.example.weather.Main.run
    Defines Edge Exists Between Definitions    ${pid}
    ...    com.example.weather.cli.Cli                         com.example.weather.cli.Cli.parse
    Defines Edge Exists Between Definitions    ${pid}
    ...    com.example.weather.service.WeatherService          com.example.weather.service.WeatherService.fetch
    Defines Edge Exists Between Definitions    ${pid}
    ...    com.example.weather.formatter.Formatter.Format      com.example.weather.formatter.Formatter.Format.JSON
    Defines Edge Exists Between File And Definition    ${pid}
    ...    src/main/java/com/example/weather/Main.java         com.example.weather.Main
    Defines Edge Exists Between File And Definition    ${pid}
    ...    src/main/java/com/example/weather/model/Forecast.java    com.example.weather.model.Forecast

Java Project Has Expected Imports
    [Documentation]    Assert IMPORTS edges from project Files into ImportedSymbol nodes
    ...                originating from java.* packages and from intra-project packages.
    [Tags]    code-indexing    code-graph
    ${pid}=    Set Variable    ${JAVA_PROJECT}[id]
    Imports Edge Exists Between File And Imported Symbol    ${pid}
    ...    src/main/java/com/example/weather/cli/Cli.java
    ...    java.io                 PrintStream
    Imports Edge Exists Between File And Imported Symbol    ${pid}
    ...    src/main/java/com/example/weather/cli/Cli.java
    ...    java.util               Arrays
    Imports Edge Exists Between File And Imported Symbol    ${pid}
    ...    src/main/java/com/example/weather/service/WeatherService.java
    ...    java.util.stream        Collectors
    Imports Edge Exists Between File And Imported Symbol    ${pid}
    ...    src/main/java/com/example/weather/Main.java
    ...    com.example.weather.model    Forecast

Ruby Project Is Indexed Again After A Push To The Default Branch
    [Documentation]    Push a new file to the ruby project after its first index. Rails writes a
    ...                code indexing task for the push, Siphon streams it to NATS, and the
    ...                dispatcher queues a new index. The new file and its class must appear.
    ...                Keep this test last: it changes the file count of the ruby project.
    [Tags]    code-indexing    code-graph
    ${pid}=    Set Variable    ${RUBY_PROJECT}[id]
    File Count For Project Is    ${pid}    ${RUBY_FILE_COUNT}
    Push File To Project    ${RUBY_PROJECT}    lib/weather_app/alert.rb    ${RUBY_ALERT_SOURCE}
    File Count For Project Is    ${pid}    ${RUBY_FILE_COUNT + 1}
    Definition Exists In Project    ${pid}    WeatherApp::Alert    Class


*** Keywords ***
Push Weather Fixtures
    ${suffix}=    Random Suffix
    ${group}=    Create Group    e2e-code-${suffix}
    ${ruby}=    Create Project    ruby-weather-${suffix}    ${group["id"]}
    Push Fixture To Project    ${ruby}    ${RUBY_FIXTURE_DIR}
    ${java}=    Create Project    java-weather-${suffix}    ${group["id"]}
    Push Fixture To Project    ${java}    ${JAVA_FIXTURE_DIR}
    Enable Orbit    ${group["id"]}
    Set Suite Variable    ${RUBY_PROJECT}    ${ruby}
    Set Suite Variable    ${JAVA_PROJECT}    ${java}

Set Engine Definition Types
    [Documentation]    The incremental engine has no Module, SingletonMethod or Record
    ...                definition type yet, so it writes Class, Method and Class.
    ${incremental}=    Evaluate    $CODE_GRAPH_INCREMENTAL == 'true'
    ${module}=    Set Variable If    ${incremental}    Class    Module
    ${singleton}=    Set Variable If    ${incremental}    Method    SingletonMethod
    ${record}=    Set Variable If    ${incremental}    Class    Record
    Set Suite Variable    ${MODULE_TYPE}    ${module}
    Set Suite Variable    ${SINGLETON_METHOD_TYPE}    ${singleton}
    Set Suite Variable    ${RECORD_TYPE}    ${record}
