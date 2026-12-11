// Same as in buildWithTestSolr, without the test Solr network
def mavenDockerArgs = '-v $HOME/.m2:/var/maven/.m2:z -v $HOME/.config:/var/maven/.config -v $HOME/.sonar:/var/maven/.sonar -u 1000 -e _JAVA_OPTIONS=-Duser.home=/var/maven -e MAVEN_CONFIG=/var/maven/.m2'

// Runs the Maven build in the given image with a throwaway Solr (compose service test-solr) on the same network.
def buildWithTestSolr(String image, String mavenArgs) {
  env.TEST_SOLR_PROJECT = "indexer-test-${env.BUILD_TAG}".toLowerCase().replaceAll(/[^a-z0-9_-]/, '-')
  try {
    // The registry login is only for the test index image; the Maven image comes from Docker Hub
    docker.withRegistry('https://nexus.intranda.com:4443/', 'jenkins-docker') {
      sh "TEST_SOLR_PORT=0 docker compose -p ${env.TEST_SOLR_PROJECT} up -d --wait test-solr"
    }
    docker.image(image).inside("-v \$HOME/.m2:/var/maven/.m2:z -v \$HOME/.config:/var/maven/.config -v \$HOME/.sonar:/var/maven/.sonar -u 1000 -e _JAVA_OPTIONS=-Duser.home=/var/maven -e MAVEN_CONFIG=/var/maven/.m2 --network ${env.TEST_SOLR_PROJECT}_default") {
      sh 'git clean -fdx'
      sh "mvn -f goobi-viewer-indexer/pom.xml ${mavenArgs} -Dtest.solr.url=http://test-solr:8983/solr/current clean verify -U"
      dependencyCheckPublisher pattern: '**/target/dependency-check-report.xml'
      stash includes: '**/target/*.jar, */src/main/resources/*.xml, */src/main/resources/other/schema.xml', name:  'app'
    }
  } finally {
    sh "docker compose -p ${env.TEST_SOLR_PROJECT} down -v || true"
  }
}

pipeline {

  agent none

  options {
    buildDiscarder logRotator(artifactDaysToKeepStr: '', artifactNumToKeepStr: '15', daysToKeepStr: '90', numToKeepStr: '')
    disableConcurrentBuilds()
  }

  environment {
    GHCR_IMAGE_BASE = 'ghcr.io/intranda/goobi-viewer-indexer'
    DOCKERHUB_IMAGE_BASE = 'intranda/goobi-viewer-indexer'
    NEXUS_IMAGE_BASE = 'nexus.intranda.com:4443/goobi-viewer-indexer'
  }

  stages {
    stage('build release') {
      when {
        anyOf {
          branch 'master';
          tag "v*"
        }
      }
      agent {label 'controller'}
      steps {
        buildWithTestSolr('maven:3-eclipse-temurin-21', '-DskipTests=false -DskipDependencyCheck=false -Dcheckstyle.skip=false -DfailOnSnapshot=true')
      }
    }


    stage('build and test-fixture') {
      when {
        not {
          anyOf {
            branch 'master';
            tag "v*"
          }
        }
      }
      parallel {
        stage('build develop') {
          agent {label 'controller'}
          steps {
            buildWithTestSolr('maven:3-eclipse-temurin-21', '-DskipTests=false -DskipDependencyCheck=false -Dcheckstyle.skip=false')
          }
        }

        stage('test-fixture') {
          // Indexes the test records of goobi-viewer-test-data with the indexer just built and compares the Solr document counts
          // per record with the published test index: missing records fail the build, changed counts mark it unstable.
          // Runs beside the tests in its own workspace and packages the indexer there without tests.
          agent {label 'controller'}
          steps {
            script {
              docker.image('maven:3-eclipse-temurin-21').inside(mavenDockerArgs) {
                sh 'git clean -fdx -e test-data'
                sh 'mvn -f goobi-viewer-indexer/pom.xml clean package -DskipTests -Dcheckstyle.skip=true -DskipDependencyCheck=true --no-transfer-progress'
              }
              env.FIXTURE_TAG = "test-fixture:${env.BUILD_TAG}".toLowerCase().replaceAll(/[^a-z0-9_:.-]/, '-')
              env.FIXTURE_PROJECT = "indexer-fixture-${env.BUILD_TAG}".toLowerCase().replaceAll(/[^a-z0-9_-]/, '-')
              def baselineImage = 'nexus.intranda.com:4443/goobi-viewer-test-solr:develop'
              def baselineCommit = ''
              docker.withRegistry('https://nexus.intranda.com:4443/', 'jenkins-docker') {
                if (sh(returnStatus: true, script: "docker pull -q ${baselineImage}") == 0) {
                  baselineCommit = sh(returnStdout: true,
                                      script: "docker inspect -f '{{index .Config.Labels \"org.goobi.testdata.commit\"}}' ${baselineImage}").trim()
                }
              }
              // Same test data as the baseline image, so that differences come from the indexer only
              def revision = baselineCommit ==~ /[0-9a-f]{40}/ ? baselineCommit : '*/develop'
              dir('test-data') {
                // Kept between builds, so only changed LFS files are downloaded
                checkout([$class: 'GitSCM', branches: [[name: revision]],
                          userRemoteConfigs: [[url: 'https://gitea.intranda.com/goobi-viewer/goobi-viewer-test-data.git',
                                               credentialsId: scm.userRemoteConfigs[0].credentialsId]],
                          extensions: [[$class: 'GitLFSPull'], [$class: 'CleanCheckout']]])
              }
              sh 'rm -rf target/indexer-ctx && mkdir -p target/indexer-ctx/usr/local/bin test-data/target && cp goobi-viewer-indexer/target/solr-Indexer.jar target/indexer-ctx/usr/local/bin/solrIndexer.jar'
              docker.withRegistry('https://nexus.intranda.com:4443/', 'jenkins-docker') {
                sh "docker build --build-context indexer=\$PWD/target/indexer-ctx --target fixture -t ${env.FIXTURE_TAG} test-data"
                sh "docker run --rm ${env.FIXTURE_TAG} cat /opt/fixture/counts.tsv > test-data/target/counts-new.tsv"
              }
              if (revision == '*/develop') {
                echo "No published test index with a test data commit (${baselineImage}): comparison skipped"
              } else {
                sh "docker run --rm ${baselineImage} cat /opt/fixture/counts.tsv > test-data/target/counts-old.tsv"
                // compare-counts: exit 0 = same records, 1 = records missing; anything else is a broken comparison
                def result = sh(returnStatus: true, script: """
                  set +e
                  cd test-data && docker compose -p ${env.FIXTURE_PROJECT} run --rm -T -u \$(id -u):\$(id -g) tools \
                    scripts/compare-counts target/counts-old.tsv target/counts-new.tsv > target/compare-counts.txt
                  rc=\$?; cat target/compare-counts.txt; exit \$rc""")
                if (result == 1) {
                  error 'Test records missing from the index built with this indexer (see compare-counts.txt)'
                } else if (result != 0) {
                  error "Comparison of the Solr document counts failed with exit code ${result}"
                }
                if (readFile('test-data/target/compare-counts.txt').contains('HINWEIS:')) {
                  unstable 'Solr document counts of test records changed (see compare-counts.txt)'
                }
              }
            }
          }
          post {
            always {
              sh "docker image rm ${env.FIXTURE_TAG} || true"
              sh "cd test-data && docker compose -p ${env.FIXTURE_PROJECT} down || true"
              archiveArtifacts artifacts: 'test-data/target/compare-counts.txt, test-data/target/counts-*.tsv', allowEmptyArchive: true
            }
          }
        }
      }
    }

    stage('sonarcloud') {
      when {
        anyOf {
          tag "v*"
          branch 'sonar_*'
        }
      }
      agent {
        docker {
          label 'controller'
          image 'maven:3-eclipse-temurin-21'
          args '-v $HOME/.m2:/var/maven/.m2:z -v $HOME/.config:/var/maven/.config -v $HOME/.sonar:/var/maven/.sonar -u 1000 -ti -e _JAVA_OPTIONS=-Duser.home=/var/maven -e MAVEN_CONFIG=/var/maven/.m2'
        }
      }
      steps {
        withCredentials([string(credentialsId: 'jenkins-sonarcloud', variable: 'TOKEN')]) {
          sh 'mvn -f goobi-viewer-indexer/pom.xml verify sonar:sonar -Dsonar.token=$TOKEN'
        }
      }
    }
    stage('deployment to maven repository') {
      agent {
        docker {
          label 'controller'
          image 'maven:3-eclipse-temurin-21'
          args '-v $HOME/.m2:/var/maven/.m2:z -v $HOME/.config:/var/maven/.config -v $HOME/.sonar:/var/maven/.sonar -u 1000 -ti -e _JAVA_OPTIONS=-Duser.home=/var/maven -e MAVEN_CONFIG=/var/maven/.m2'
        }
      }
      when {
        anyOf {
          tag "v*"
          branch 'develop'
        }
      }
      steps {
        sh 'mvn -f goobi-viewer-indexer/pom.xml deploy'
      }
    }
    stage('build and and publish docker image') {
      agent {label 'controller'}
      when {
        anyOf {
          tag "v*"
          branch 'develop'
          expression { return env.BRANCH_NAME =~ /_docker$/ }
        }
      }
      steps {
        unstash 'app'
        withCredentials([
          usernamePassword(
            credentialsId: 'jenkins-github-container-registry',
            usernameVariable: 'GHCR_USER',
            passwordVariable: 'GHCR_PASS'
          ),
          usernamePassword(
            credentialsId: '0b13af35-a2fb-41f7-8ec7-01eaddcbe99d',
            usernameVariable: 'DOCKERHUB_USER',
            passwordVariable: 'DOCKERHUB_PASS'
          ),
          usernamePassword(
            credentialsId: 'jenkins-docker',
            usernameVariable: 'NEXUS_USER',
            passwordVariable: 'NEXUS_PASS'
          )
        ]) {
          sh '''
            # Login to registries
            echo "$GHCR_PASS" | docker login ghcr.io -u "$GHCR_USER" --password-stdin
            echo "$DOCKERHUB_PASS" | docker login docker.io -u "$DOCKERHUB_USER" --password-stdin
            echo "$NEXUS_PASS" | docker login nexus.intranda.com:4443 -u "$NEXUS_USER" --password-stdin

            # Setup QEMU and Buildx
            docker buildx create --name multiarch-builder --use || docker buildx use multiarch-builder
            docker buildx inspect --bootstrap

            # Tag logic
            TAGS=""
            if [ ! -z "$TAG_NAME" ]; then
              TAGS="$TAGS -t $GHCR_IMAGE_BASE:$TAG_NAME -t $DOCKERHUB_IMAGE_BASE:$TAG_NAME -t $NEXUS_IMAGE_BASE:$TAG_NAME -t $GHCR_IMAGE_BASE:latest -t $DOCKERHUB_IMAGE_BASE:latest -t $NEXUS_IMAGE_BASE:latest"
            elif [ "$GIT_BRANCH" = "origin/develop" ] || [ "$GIT_BRANCH" = "develop" ]; then
              TAGS="$TAGS -t $GHCR_IMAGE_BASE:develop -t $DOCKERHUB_IMAGE_BASE:develop -t $NEXUS_IMAGE_BASE:develop"
            elif echo "$GIT_BRANCH" | grep -q "_docker$"; then
              TAG_SUFFIX=$(echo "$GIT_BRANCH" | sed 's/_docker$//' | sed 's|/|_|g')
              TAGS="$TAGS -t $GHCR_IMAGE_BASE:$TAG_SUFFIX -t $DOCKERHUB_IMAGE_BASE:$TAG_SUFFIX -t $NEXUS_IMAGE_BASE:$TAG_SUFFIX"
            else
              echo "No matching tag, skipping build."
              exit 0
            fi

            # Build and push to all registries
            docker buildx build --build-arg build=false \
              --no-cache \
              --platform linux/amd64,linux/arm64/v8 \
              $TAGS \
              --push .
          '''
        }
      }
    }
  }
  post {
    always {
      node('controller') {
        junit "**/target/surefire-reports/*.xml"
        step([
          $class           : 'JacocoPublisher',
          execPattern      : 'goobi-viewer-indexer/target/jacoco.exec',
          classPattern     : 'goobi-viewer-indexer/target/classes/',
          sourcePattern    : 'goobi-viewer-indexer/src/main/java',
          exclusionPattern : '**/*Test.class'
        ])
        recordIssues (
          enabledForFailure: true, aggregatingResults: false,
          tools: [checkStyle(pattern: '**/target/checkstyle-result.xml', reportEncoding: 'UTF-8')]
        )
      }
    }
    success {
      node('controller') {
        archiveArtifacts artifacts: '**/target/*.jar, */src/main/resources/*.xml, */src/main/resources/other/solrindexer.service', fingerprint: true
      }
    }
    changed {
      emailext(
        subject: '${DEFAULT_SUBJECT}',
        body: '${DEFAULT_CONTENT}',
        recipientProviders: [requestor(),culprits()],
        attachLog: true
      )
    }
  }
}
/* vim: set ts=2 sw=2 tw=120 et :*/
